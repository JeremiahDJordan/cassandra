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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.io.util.File;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.MemtableSwitch;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The same writes to two tables, of which one has the rows in parts, in several SSTables and memtables, and the other one has all rows in a memtable. All searches have to
 * find the same. A failure gives the seed, which {@link #check} takes, and the writes to the rows that are missing or too many.
 */
public class RandomPartsTest extends JsonIndexTester
{
    private static final long SECONDS = 20;
    private static final int IDS = 40;
    private static final int SEARCHES = 250;

    private static final int MAX_LIMIT = 5000;
    private static final String LONG_KEY = "k".repeat(1050);

    private static final String[] COLUMNS = { "a", "e", "s", "c", "u", "g", "f", "fl", "mm", "ml", "t", "w", "wf", "lt", "nums", "tags", "attr", "lm", "sm",
                                                "ip", "day", "tod", "uu", "tu", "ok", "num", "big", "dec", "at", "hex", "nt", "lu", "mt" };
    /** The columns with other types, whose values are at these paths, in CQL and as literals of a search. */
    private static final Map<String, String[][]> OTHERS = Map.ofEntries(Map.entry("ip", new String[][]{ { "'10.0.0.1'", "'10.0.0.2'", "'::1'" }, { "\"10.0.0.1\"", "\"10.0.0.2\"", "\"::1\"" } }),
                                                                        Map.entry("day", new String[][]{ { "'2020-01-02'", "'1960-01-01'" }, { "\"2020-01-02\"", "\"1960-01-01\"" } }),
                                                                        Map.entry("tod", new String[][]{ { "'10:11:12'", "'00:00:00'" }, { "\"10:11:12\"", "\"00:00:00\"" } }),
                                                                        Map.entry("uu", new String[][]{ { "123e4567-e89b-12d3-a456-426614174000", "00000000-e89b-42d3-a456-426614174000" }, { "\"123e4567-e89b-12d3-a456-426614174000\"", "\"00000000-e89b-42d3-a456-426614174000\"" } }),
                                                                        Map.entry("tu", new String[][]{ { "50554d6e-29bb-11e5-b345-feff819cdc9f", "123e4567-e89b-12d3-a456-426614174000" }, { "\"50554d6e-29bb-11e5-b345-feff819cdc9f\"", "\"123e4567-e89b-12d3-a456-426614174000\"" } }),
                                                                        Map.entry("ok", new String[][]{ { "true", "false" }, { "true", "false" } }),
                                                                        Map.entry("num", new String[][]{ { "1.5", "-0.0", "0", "NaN", "Infinity", "-Infinity" }, { "1.5", "0", "\"NaN\"", "\"Infinity\"" } }),
                                                                        Map.entry("big", new String[][]{ { "7", "123456789012345678901234567890", "123456789012345678901234567891" }, { "7", "123456789012345678901234567890" } }),
                                                                        Map.entry("dec", new String[][]{ { "7", "1.5", "0.1" }, { "7", "1.5" } }),
                                                                        Map.entry("at", new String[][]{ { "0", "1766966400000", "-1" }, { "0", "\"2025-12-29T00:00:00Z\"", "{\"$date\": -1}" } }),
                                                                        Map.entry("hex", new String[][]{ { "0x", "0xcafe", "0xca" }, { "\"0x\"", "\"0xcafe\"", "\"0xca\"" } }));
    private static final String[] PATHS_OF_OTHERS = { "ip", "day", "tod", "uu", "tu", "ok", "num", "big", "dec", "at", "hex" };
    private static final String[] INTS = { "a", "e", "u.x", "u.m.x", "g.x", "g.m.x", "f.x", "f.y", "mm.j.x", "mm.k.x", "mm.k.y", "ml.k.0", "ml.k.1", "fl.0", "fl.1", "nums.0", "nums.1", "t.0", "tags.0", "attr.x", "attr.y", "lm.0.x", "lm.1.x", "lm.0.y", "sm.0.x", "sm.1.y", "nt.0", "nt.1.0", "nt.1.1", "nt.2.x", "lu.0.x", "lu.1.m.y", "mt.k.0", "id" };
    private static final String[] TEXTS = { "s", "c", "u.y", "g.y", "t.1", "w.j", "w.k", "lt.0", "lt.1", "wf.j", "nt.2.y", "lu.0.y", "mt.k.1" };
    private static final String[] CONTAINERS = { "u", "g", "f", "fl", "mm", "mm.k", "ml", "ml.k", "nums", "tags", "t", "w", "wf", "lt", "attr", "u.m", "g.m", "lm", "lm.0", "lm.1", "sm", "sm.0", "nt", "nt.1", "nt.2", "lu", "lu.0", "mt", "mt.k" };
    private static final String[] INT_LISTS = { "fl", "ml.k", "nums", "tags" };
    private static final String[] OBJECTS = { "u.m", "g.m", "f", "mm.k", "attr", "lm.0", "lm.1", "sm.0", "sm.1" };
    private static final String[] OBJECT_LISTS = { "lm", "sm" };
    private static final String[] TEXT_PATHS = { "s", "c", "lt", "w.j", "w.k", "u.y", "wf.j", "wf.k" };
    private static final String[] WORDS = { "red", "fox", "blue", "dog" };

    private Random random;
    /** The columns of the writes and the searches, {@code null} for all. */
    private TreeSet<String> columnsUsed;
    /** What the index keeps for a sort or a missing value is used by later searches of the same kind. */
    private final List<String> filters = new ArrayList<>();
    private boolean purges;
    private int maxTime = 9;
    private int maxColumns = 4;
    private boolean isSwitching;
    /** During the last round, if there is one. */
    @Nullable
    private MemtableSwitch memtables;
    /** Whether all writes of a round are values of the first column, take it away, or write the other one, each later than the ones before. A compaction can purge a deletion then. */
    private Kind kind = Kind.ANY;

    private enum Kind
    {
        VALUES, DELETIONS, OTHERS, ANY
    }
    /** The times of the writes are after this. An older one could come back to life by a purge, which the other table doesn't have. */
    private int purgedUpTo;
    private final List<String> sorts = new ArrayList<>();

    private CompletableFuture<Void> flushSlowly() throws Throwable
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Injections.inject(Injections.newPause("slow_flush_" + UUID.randomUUID(), 6000)
                                    .add(InvokePointBuilder.newInvokePoint().onClass(SSTableSegments.class.getName()).onMethod("prepare").atEntry()).build());
        CompletableFuture<Void> flushed = CompletableFuture.runAsync(this::flush);
        while (table.getTracker().getView().flushingMemtables.isEmpty() || table.getTracker().getView().liveMemtables.size() > 1)
            Thread.sleep(1);
        return flushed;
    }

    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    @After
    public void restore()
    {
        SharedRows.rowsOfAPart = 1 << 18;
        VersionPairs.InMemory.minAddedBeforeCleanUp = 4096;
        UpdatedRowsCache.maxBytes = 16 << 20;
        ConditionChoice.readsWithoutIndex = -1;
        RandomRowIndexTest.setBatches(false);
    }

    @Test
    public void testAllColumns() throws Throwable
    {
        checkForSomeTime(false, false);
    }

    /**
     * More writes to the same columns of a row.
     */
    @Test
    public void testFewColumns() throws Throwable
    {
        checkForSomeTime(true, false);
    }

    /**
     * Many writes to one or two columns, often older than the ones before, with a few searches between them.
     */
    @Test
    public void testOneColumn() throws Throwable
    {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(SECONDS);
        maxTime = 3;
        maxColumns = 2;
        for (long seed = System.nanoTime(); System.nanoTime() < end; seed++)
            check(seed, true, false);
    }

    /**
     * The last parts are in two memtables, and writes come to both of them between the searches.
     */
    @Test
    public void testDuringAMemtableSwitch() throws Throwable
    {
        isSwitching = true;
        checkForSomeTime(true, false);
    }

    /**
     * The last parts are in two memtables, of which one is being flushed.
     */
    @Test
    public void testDuringFlush() throws Throwable
    {
        checkForSomeTime(false, true);
    }

    private void checkForSomeTime(boolean hasFewColumns, boolean isFlushing) throws Throwable
    {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(SECONDS);
        for (long seed = System.nanoTime(); System.nanoTime() < end; seed++)
            check(seed, hasFewColumns, isFlushing);
    }

    private void check(long seed, boolean hasFewColumns, boolean isFlushing) throws Throwable
    {
        random = new Random(seed);
        columnsUsed = null;
        filters.clear();
        sorts.clear();
        purges = random.nextBoolean();
        purgedUpTo = 0;
        // the lists can miss an sstable as long as the background is busy
        if (hasFewColumns)
        {
            List<String> all = new ArrayList<>(List.of(COLUMNS));
            Collections.shuffle(all, random);
            columnsUsed = new TreeSet<>(all.subList(0, maxColumns / 2 + random.nextInt(1 + maxColumns / 2)));
        }
        SharedRows.rowsOfAPart = random.nextBoolean() ? 2 : 1 << 18;
        VersionPairs.InMemory.minAddedBeforeCleanUp = random.nextBoolean() ? 2 : 4096;
        // whether what a flush adds is looked up, or found with a walk through all rows
        RandomRowIndexTest.setBatches(random.nextBoolean());
        // what searches keep for others can go at any time
        UpdatedRowsCache.maxBytes = random.nextInt(3) > 0 ? 16 << 20 : random.nextBoolean() ? 0 : random.nextInt(2000);

        String type = createType("CREATE TYPE %s (x int, y text, m frozen<map<text, int>>)");
        String columns = " (id int PRIMARY KEY, a int, e int, s text, c text, u " + type + ", g frozen<" + type + ">, f frozen<map<text, int>>, fl frozen<list<int>>, " +
                         "mm map<text, frozen<map<text, int>>>, ml map<text, frozen<list<int>>>, t tuple<int, text>, w map<text, text>, wf frozen<map<text, text>>, lt list<text>, " +
                         "nums list<int>, tags set<int>, attr map<text, int>, lm list<frozen<map<text, int>>>, sm set<frozen<map<text, int>>>, p map<text, double>, v vector<float, 2>, " +
                         "ip inet, day date, tod time, uu uuid, tu timeuuid, ok boolean, num double, big varint, dec decimal, at timestamp, hex blob, " +
                         "nt tuple<int, frozen<list<int>>, frozen<" + type + ">>, lu list<frozen<" + type + ">>, mt map<text, frozen<tuple<int, text>>>)";
        String options = " () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 's, c, lt, w.*, u.y, wf.*', 'pattern_paths': 's, w.j'}";
        String whole = KEYSPACE + '.' + createTable("CREATE TABLE %s" + columns);
        disableCompaction();
        String wholeIndex = createIndex("CREATE CUSTOM INDEX ON %s" + options);
        // its sstables are imported into the next one
        String others = KEYSPACE + '.' + createTable("CREATE TABLE %s" + columns);
        ColumnFamilyStore othersTable = getCurrentColumnFamilyStore();
        disableCompaction();
        String parts = KEYSPACE + '.' + createTable("CREATE TABLE %s" + columns + " WITH gc_grace_seconds = " + (purges ? 0 : 864000));
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s" + options);

        // of each row
        Map<Integer, List<String>> steps = new TreeMap<>();
        Map<Integer, String> last = new HashMap<>();
        CompletableFuture<Void> flushed = null;
        try
        {
            int rounds = 2 + random.nextInt(maxColumns == 2 ? 12 : hasFewColumns ? 5 : 3);
            int searches = maxColumns == 2 ? SEARCHES / 4 : SEARCHES;
            for (int round = 0; round < rounds; round++)
            {
                kind = maxColumns > 2 || columnsUsed.size() < 2 ? Kind.ANY : Kind.values()[random.nextInt(4)];
                for (int id = 0; id < IDS; id++)
                {
                    for (int i = random.nextInt(3); i > 0; i--)
                    {
                        if (kind == Kind.ANY && random.nextInt(20) == 0 && writeLongKey(id, steps, parts, whole))
                            continue;
                        // versions of a row in several sources that have the same place in an order
                        String write = kind == Kind.ANY && last.containsKey(id) && random.nextInt(6) == 0
                                       ? last.get(id).replaceFirst("TIMESTAMP \\d+", "TIMESTAMP " + (purgedUpTo + 1 + random.nextInt(maxTime)))
                                       : write() + id;
                        last.put(id, write);
                        steps.computeIfAbsent(id, key -> new ArrayList<>()).add(write.replace("#T", "t"));
                        write(write, parts, whole);
                    }
                }
                // while the memtable has parts of the same rows; during a switch each flush waits for its end
                if (random.nextInt(4) == 0 && memtables == null)
                {
                    importWrites(steps, whole, others, othersTable);
                    for (int i = 0; i < searches / 8; i++)
                        compareSearch(seed, whole, wholeIndex, parts, steps);
                }
                if (isFlushing && round >= rounds - 2)
                {
                    if (round == rounds - 2 && !getCurrentColumnFamilyStore().getCurrentMemtable().isClean())
                    {
                        flushed = flushSlowly();
                        addStep(steps, "-- a flush begins");
                    }
                    continue;
                }
                if (isSwitching && round >= rounds - 2)
                {
                    if (round == rounds - 2)
                    {
                        memtables = new MemtableSwitch(getCurrentColumnFamilyStore());
                        addStep(steps, "-- a switch begins");
                    }
                    continue;
                }
                if (round < rounds - 1 || random.nextBoolean())
                {
                    // the results of both are written at the same time
                    Future<?> compaction = random.nextInt(4) == 0 ? compactSome() : null;
                    flush();
                    if (compaction != null)
                        FBUtilities.waitOnFuture(compaction);
                    addStep(steps, compaction == null ? "-- flush" : "-- flush and compact some");
                    // the compaction can purge a deletion before it knows of older writes that are flushed, which brings them back
                    if (purges && compaction != null && !rows(parts).equals(rows(whole)))
                        return;
                }
                if (random.nextBoolean())
                {
                    for (int i = 0; i < searches / 4; i++)
                        compareSearch(seed, whole, wholeIndex, parts, steps);
                    addStep(steps, "-- searches");
                }
                if (random.nextInt(purges ? 2 : 6) == 0)
                {
                    FBUtilities.waitOnFuture(compactSome());
                    addStep(steps, "-- compact some");
                }
                else if (random.nextInt(12) == 0 && getCurrentColumnFamilyStore().getLiveSSTables().size() <= 4)
                {
                    SharedRowsTest.importCopies(getCurrentColumnFamilyStore());
                    addStep(steps, "-- import copies of all sstables");
                }
            }
            for (int i = 0; i < searches && !(isFlushing && (flushed == null || flushed.isDone())); i++)
            {
                if (isSwitching && random.nextInt(4) == 0)
                {
                    int id = random.nextInt(IDS);
                    String write = write() + id;
                    steps.computeIfAbsent(id, key -> new ArrayList<>()).add(write.replace("#T", "t"));
                    write(write, parts, whole);
                }
                compareSearch(seed, whole, wholeIndex, parts, steps);
            }
        }
        finally
        {
            if (flushed != null)
                flushed.join();
            if (memtables != null)
                memtables.close();
            memtables = null;
            Injections.deleteAll();
        }
    }

    /**
     * @return the steps of the rows that are counted one time too many or too few by themselves
     */
    private String countedWrongly(String parts, String filter, List<Integer> expected, Map<Integer, List<String>> steps) throws Throwable
    {
        StringBuilder wrong = new StringBuilder();
        for (int id = 0; id < IDS; id++)
        {
            long count = executeSearch("SELECT count(*) FROM " + parts + " WHERE expr(" + index + ", ?)", "{\"filter\": {\"$and\": [{\"id\": {\"$gte\": " + id + ", \"$lte\": " + id + "}}, " + filter + "]}}").one().getLong("count");
            if (count != (expected.contains(id) ? 1 : 0))
                wrong.append('\n').append(id).append(" is counted ").append(count).append(" times: ").append(String.join("; ", steps.getOrDefault(id, List.of())));
        }
        return wrong.toString();
    }

    private void importWrites(Map<Integer, List<String>> steps, String whole, String others, ColumnFamilyStore othersTable) throws Throwable
    {
        for (int id = 0; id < IDS; id++)
        {
            if (random.nextBoolean())
                continue;
            String write = write() + id;
            // it depends on the list that the row has
            if (write.contains("nums[") || write.contains(" - ["))
                continue;
            steps.computeIfAbsent(id, key -> new ArrayList<>()).add("imported " + write.replace("#T", "t"));
            write(write, others, whole);
        }
        othersTable.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        String name = "import" + UUID.randomUUID();
        othersTable.snapshotWithoutMemtable(name);
        Set<String> directories = new HashSet<>();
        for (File directory : othersTable.getDirectories().getCFDirectories())
        {
            File snapshot = Directories.getSnapshotDirectory(directory, name);
            if (snapshot.exists())
                directories.add(snapshot.absolutePath());
        }
        assertThat(getCurrentColumnFamilyStore().importNewSSTables(directories, false, false, false, false, false, false, true)).isEmpty();
        othersTable.clearSnapshot(name);
        othersTable.truncateBlockingWithoutSnapshot();
        addStep(steps, "-- import");
    }

    /**
     * @return one of the last searches in most cases
     */
    private String again(List<String> before, Supplier<String> next)
    {
        if (!before.isEmpty() && random.nextInt(3) > 0)
            return before.get(random.nextInt(before.size()));
        String chosen = next.get();
        if (chosen != null && before.size() < 4)
            before.add(chosen);
        return chosen;
    }

    private static void addStep(Map<Integer, List<String>> steps, String step)
    {
        steps.values().forEach(ofRow -> ofRow.add(step));
    }

    /**
     * Called before each search.
     */
    protected void prepareSearch(Random random)
    {
    }

    private void compareSearch(long seed, String whole, String wholeIndex, String parts, Map<Integer, List<String>> steps) throws Throwable
    {
        prepareSearch(random);
        boolean isRanked = random.nextInt(5) == 0;
        ConditionChoice.readsWithoutIndex = random.nextInt(isRanked ? 3 : 8) == 0 ? random.nextInt(6) : -1;
        String filter = random.nextInt(isRanked ? 2 : 6) == 0 ? null : again(filters, () -> condition(2));
        String sort = isRanked ? "\"$search\": " + words(anyPaths(), true) : again(sorts, this::sort);
        String expression = '{' + (filter == null ? "" : "\"filter\": " + filter) + (filter == null || sort == null ? "" : ", ") + (sort == null ? "" : "\"sort\": {" + sort + '}') + '}';
        int limit = isRanked ? 1000 : random.nextInt(3) == 0 ? 1 + random.nextInt(8) : MAX_LIMIT;
        int pageSize = isRanked ? MAX_LIMIT : PAGE_SIZES[random.nextInt(PAGE_SIZES.length)];
        String where = random.nextInt(4) == 0 ? keys() : "";
        List<Integer> expected;
        try
        {
            expected = ids(whole, wholeIndex, where, expression, limit, MAX_LIMIT);
        }
        catch (InvalidQueryException e)
        {
            // some combinations aren't supported
            return;
        }
        // of all queries of the node together, a few KiB to about 1 MiB for one
        int memoryKiB = random.nextInt(4) == 0 ? 64 << random.nextInt(10) : 0;
        String search = "seed " + seed + ": " + where + expression + " limit " + limit + " in pages of " + pageSize + (memoryKiB == 0 ? "" : " with " + memoryKiB + " KiB");
        List<Integer> found;
        try (WithProperties memory = new WithProperties())
        {
            if (memoryKiB > 0)
                memory.set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, memoryKiB + "KiB");
            found = ids(parts, index, where, expression, limit, pageSize);
        }
        catch (Throwable t)
        {
            if (memoryKiB > 0 && t instanceof InvalidRequestException && t.getMessage().contains("too expensive"))
                return;
            throw new AssertionError(search, t);
        }
        if (isRanked)
        {
            // the statistics of the words, and so the scores, depend on the parts
            Collections.sort(found);
            Collections.sort(expected);
        }
        if (!found.equals(expected))
        {
            TreeSet<Integer> different = new TreeSet<>(expected);
            different.removeAll(found);
            TreeSet<Integer> more = new TreeSet<>(found);
            more.removeAll(expected);
            different.addAll(more);
            StringBuilder message = new StringBuilder(search).append("\nfound ").append(found).append("\nnot   ").append(expected);
            for (int id : different)
                message.append('\n').append(String.join("; ", steps.getOrDefault(id, List.of())));
            throw new AssertionError(message);
        }
        if (filter != null && !isRanked && limit == MAX_LIMIT)
        {
            long count = executeSearch("SELECT count(*) FROM " + parts + " WHERE " + where + "expr(" + index + ", ?)", expression).one().getLong("count");
            if (count != expected.size())
                throw new AssertionError(search + "\ncounted " + count + ", not " + expected.size() + countedWrongly(parts, filter, expected, steps));
            if (where.isEmpty() && sort == null)
                countInRanges(search, expression, expected.size());
        }
    }

    /**
     * A coordinator can ask a node for a part of its rows. The index doesn't count for each filter.
     */
    private void countInRanges(String search, String expression, int expected)
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) searchCommand("SELECT count(*) FROM %s WHERE expr(" + index + ", '" + expression.replace("'", "''").replace("%", "%%") + "')");
        Token least = table.getPartitioner().getMinimumToken();
        Token middle = new Murmur3Partitioner.LongToken(random.nextLong());
        long all = 0;
        for (Range<PartitionPosition> range : List.of(Range.makeRowRange(least, middle), Range.makeRowRange(middle, least)))
        {
            OptionalLong count = ((JsonIndex) table.indexManager.getIndexByName(index)).countRanges(command, List.of(range), PageLimit.ofSteps(command));
            if (count.isEmpty())
                return;
            all += count.getAsLong();
        }
        assertThat(all).as(search + " in two ranges").isEqualTo(expected);
    }

    /**
     * Searches of some keys don't see all sstables, and use what others have found out.
     */
    private String keys()
    {
        long token = random.nextLong();
        switch (random.nextInt(4))
        {
            case 0:
                return "id = " + random.nextInt(IDS) + " AND ";
            case 1:
                return "id IN (" + random.nextInt(IDS) + ", " + random.nextInt(IDS) + ") AND ";
            case 2:
                return "token(id) > " + token + " AND ";
            default:
                return "token(id) > " + token + " AND token(id) <= " + Math.max(token, token + (1L << 58)) + " AND ";
        }
    }

    private List<Integer> ids(String table, String index, String where, String expression, int limit, int pageSize) throws Throwable
    {
        List<Integer> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : searchRows("SELECT id FROM " + table + " WHERE " + where + "expr(" + index + ", ?) LIMIT " + limit, pageSize, expression))
            ids.add(row.getInt("id"));
        return ids;
    }

    /**
     * @return the rows of the table, read without the index
     */
    private Set<String> rows(String table) throws Throwable
    {
        Set<String> rows = new HashSet<>();
        for (com.datastax.driver.core.Row row : executeNet("SELECT * FROM " + table))
            rows.add(row.toString());
        return rows;
    }

    /**
     * Writes a map with a key that is too long for the index, so that the row isn't in it whole. A client can't, but a replica takes what it gets.
     */
    private boolean writeLongKey(int id, Map<Integer, List<String>> steps, String... tables)
    {
        String column = random.nextBoolean() ? "attr" : "f";
        if (columnsUsed != null && !columnsUsed.contains(column))
            return false;
        int time = purgedUpTo + 1 + random.nextInt(maxTime);
        Map<String, Integer> map = random.nextBoolean() ? Map.of(LONG_KEY, 1) : Map.of(LONG_KEY, 1, "x", random.nextInt(4));
        Integer other = random.nextBoolean() || columnsUsed != null && !columnsUsed.contains("a") ? null : random.nextInt(4);
        for (String table : tables)
        {
            TableMetadata metadata = Keyspace.open(KEYSPACE).getColumnFamilyStore(table.substring(table.indexOf('.') + 1)).metadata();
            RowUpdateBuilder update = new RowUpdateBuilder(metadata, time, id).noRowMarker().add(column, map);
            if (other != null)
                update.add("a", other);
            update.build().applyUnsafe();
        }
        steps.computeIfAbsent(id, key -> new ArrayList<>()).add("UPDATE t USING TIMESTAMP " + time + " SET " + column + " = " + map.toString().replace(LONG_KEY, "<long>") +
                                                               (other == null ? "" : ", a = " + other) + " WHERE id = " + id);
        return true;
    }

    private void write(String write, String... tables) throws Throwable
    {
        for (String table : tables)
        {
            try
            {
                if (memtables != null && table == tables[0] && random.nextBoolean())
                    memtables.writeToOld(write.replace("#T", table));
                else
                    execute(write.replace("#T", table));
            }
            catch (InvalidRequestException e)
            {
                if (!write.contains("nums["))
                    throw e;
            }
        }
    }

    private Future<?> compactSome()
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        List<Descriptor> some = new ArrayList<>();
        for (SSTableReader sstable : table.getLiveSSTables())
        {
            if (random.nextBoolean())
                some.add(sstable.descriptor);
        }
        if (some.isEmpty())
            return ImmediateFuture.success(null);
        if (purges)
            purgedUpTo += maxTime;
        return CompactionManager.instance.submitUserDefined(table, some, purges ? FBUtilities.nowInSeconds() + 100 : CompactionManager.NO_GC);
    }

    private String write()
    {
        if (kind != Kind.ANY)
            return "UPDATE #T USING TIMESTAMP " + (purgedUpTo + 1 + kind.ordinal()) + " SET " + setOfKind() + " WHERE id = ";
        String at = " USING TIMESTAMP " + (purgedUpTo + 1 + random.nextInt(maxTime));
        if (random.nextInt(14) == 0)
            return "DELETE FROM #T" + at + " WHERE id = ";
        if (random.nextInt(14) == 0)
            return "UPDATE #T" + at + " SET v = [1, 2] WHERE id = ";
        List<String> sets = new ArrayList<>();
        List<String> columns = new ArrayList<>();
        for (int i = random.nextInt(4); i >= 0; i--)
        {
            String set = set();
            String column = set.split("[ \\[.]")[0];
            for (int tries = 0; columnsUsed != null && !columnsUsed.contains(column) && tries < 1000; tries++)
            {
                set = set();
                column = set.split("[ \\[.]")[0];
            }
            if (!columns.contains(column))
            {
                columns.add(column);
                sets.add(set);
            }
        }
        return "UPDATE #T" + at + " SET " + String.join(", ", sets) + " WHERE id = ";
    }

    private String setOfKind()
    {
        while (true)
        {
            String set = set();
            boolean isOfFirst = set.split("[ \\[.]")[0].equals(columnsUsed.first());
            if (kind == Kind.OTHERS ? !isOfFirst && columnsUsed.contains(set.split("[ \\[.]")[0]) : isOfFirst && set.endsWith("null") == (kind == Kind.DELETIONS))
                return set;
        }
    }

    private String set()
    {
        switch (random.nextInt(36))
        {
            case 0: return "a = " + anyOf(number(), number(), "null");
            case 1: return "e = " + anyOf(number(), "blobAsInt(0x)", "null");
            case 2: return "s = " + anyOf(text(), text(), "''", "null");
            case 3: return "c = " + anyOf(text(), text(), "null");
            case 4: return "u = " + anyOf(ofType(), ofType(), "null");
            case 5: return "u.x = " + anyOf(number(), "null");
            case 6: return "u.y = " + anyOf(text(), "null");
            case 7: return "u.m = " + anyOf(map(), "null");
            case 8: return "g = " + anyOf(ofType(), ofType(), "null");
            case 9: return "f = " + anyOf(map(), map(), "null");
            case 10: return "fl = " + anyOf(list(), list(), "null");
            case 11: return "mm = " + anyOf("{'k': " + map() + '}', "{'j': " + map() + ", 'k': " + map() + '}', "null");
            case 12: return "mm['" + anyOf("j", "k") + "'] = " + anyOf(map(), map(), "null");
            case 13: return "ml['k'] = " + anyOf(list(), list(), "null");
            case 14: return "t = " + anyOf("(" + number() + ", " + text() + ')', "(" + number() + ", null)", "(null, " + text() + ')', "null");
            case 15: return "w['" + anyOf("j", "k") + "'] = " + anyOf(text(), text(), "null");
            case 16: return "wf = " + anyOf("{'j': " + text() + '}', "{'k': " + text() + '}', "{'j': " + text() + ", 'k': " + text() + '}', "null");
            case 17: return "lt = " + anyOf("[" + text() + ']', "lt + [" + text() + ']', "[" + text() + "] + lt", "lt - [" + text() + ']', "null");
            case 18:
            case 19: return "nums = " + anyOf(list(), "nums + " + list(), list() + " + nums", "nums - " + list(), "null");
            case 20: return "tags = " + anyOf("{" + number() + '}', "tags + {" + number() + '}', "tags - {" + number() + '}', "null");
            case 21: return "attr = " + anyOf(map(), "null");
            case 23: return "lm = " + anyOf("[" + map() + ']', "[" + map() + "] + lm", "lm + [" + map() + ']', "lm - [" + map() + ']', "null");
            case 24: return "sm = " + anyOf("{" + map() + '}', "sm + {" + map() + '}', "sm - {" + map() + '}', "null");
            case 22: return "attr['" + anyOf("x", "y") + "'] = " + anyOf(number(), "null");
            case 27: return "nt = " + anyOf("(" + anyOf(number(), "null") + ", " + anyOf(list(), "null") + ", " + anyOf(ofType(), "null") + ')', "null");
            case 28: return "lu = " + anyOf("[" + ofType() + ']', "[" + ofType() + "] + lu", "lu + [" + ofType() + ']', "null");
            case 29: return "mt['k'] = " + anyOf("(" + number() + ", " + text() + ')', "(null, " + text() + ')', "(" + number() + ", null)", "null");
            case 30:
            case 31:
            case 32:
            case 33:
            case 34:
            case 35:
                String other = anyOf(PATHS_OF_OTHERS, true);
                String[] values = OTHERS.containsKey(other) ? OTHERS.get(other)[0] : new String[]{ "null" };
                return other + " = " + (random.nextInt(5) == 0 ? "null" : values[random.nextInt(values.length)]);
            default: return "p['" + anyOf("lat", "lon") + "'] = " + anyOf("1", "5", "null");
        }
    }

    private String number()
    {
        return Integer.toString(random.nextInt(4));
    }

    private String word()
    {
        return anyOf(WORDS);
    }

    private String text()
    {
        return '\'' + anyOf(word(), word() + ' ' + word(), word() + ' ' + word() + ' ' + word()) + '\'';
    }

    private String map()
    {
        return anyOf("{'x': " + number() + '}', "{'y': " + number() + '}', "{'x': " + number() + ", 'y': " + number() + '}');
    }

    private String list()
    {
        return anyOf("[" + number() + ']', "[" + number() + ", " + number() + ']', "[" + number() + ", " + number() + ", " + number() + ']');
    }

    private String ofType()
    {
        List<String> fields = new ArrayList<>();
        if (random.nextBoolean())
            fields.add("x: " + number());
        if (random.nextBoolean())
            fields.add("y: " + text());
        if (random.nextBoolean())
            fields.add("m: " + map());
        return fields.isEmpty() ? "{x: " + number() + '}' : '{' + String.join(", ", fields) + '}';
    }

    private String anyPath()
    {
        return anyOf(anyOf(INTS, true), anyOf(TEXTS, true), anyOf(CONTAINERS, true), anyOf(PATHS_OF_OTHERS, true));
    }

    private String anyPaths()
    {
        List<String> paths = new ArrayList<>();
        for (int i = random.nextInt(3); i >= 0; i--)
        {
            String path = anyOf(TEXT_PATHS, true);
            if (!paths.contains(path))
                paths.add(path);
        }
        return String.join(", ", paths);
    }

    private String json(String word)
    {
        return '"' + word + '"';
    }

    private String someWords()
    {
        List<String> words = new ArrayList<>(List.of(WORDS));
        Collections.shuffle(words, random);
        return json(String.join(" ", words.subList(0, 1 + random.nextInt(3))));
    }

    private String words(String paths, boolean isSort)
    {
        String members = "\"query\": " + someWords();
        if (isSort)
            members += ", \"path\": [\"" + paths.replace(", ", "\", \"") + "\"]";
        String criteria = anyOf("", ", \"matchCriteria\": \"any\"", ", \"matchCriteria\": \"all\"", ", \"minimumShouldMatch\": 2");
        members += criteria;
        members += anyOf("", "", ", \"prefix\": true", ", \"fuzzy\": {\"maxEdits\": 1}");
        if (isSort)
            members += anyOf("", ", \"type\": \"best_fields\"", ", \"type\": \"cross_fields\"", ", \"type\": \"most_fields\"");
        return '{' + members + '}';
    }

    private String sort()
    {
        Map<String, String> fields = new TreeMap<>();
        for (int i = random.nextInt(4); i > 0; i--)
        {
            // an order is only possible by the first element of an array
            fields.put(anyOf(anyOf(INTS, true), anyOf(INTS, true), anyOf(TEXTS, true), anyOf(PATHS_OF_OTHERS, true)).replaceAll("\\.[1-9]\\b", ".0"), anyOf("1", "-1", "{\"order\": \"asc\", \"missing\": \"_last\"}", "{\"order\": \"desc\", \"missing\": \"_first\"}"));
        }
        if (fields.isEmpty())
            return null;
        List<String> all = new ArrayList<>();
        fields.forEach((path, order) -> all.add(json(path) + ": " + order));
        Collections.shuffle(all, random);
        return String.join(", ", all);
    }

    private String condition(int depth)
    {
        if (depth > 0 && random.nextInt(3) == 0)
        {
            List<String> members = new ArrayList<>();
            for (int i = 1 + random.nextInt(2); i >= 0; i--)
                members.add(condition(depth - 1));
            String operator = anyOf("$and", "$or", "$nor", "$not");
            return operator.equals("$not") ? "{\"$not\": " + members.get(0) + '}' : "{\"" + operator + "\": [" + String.join(", ", members) + "]}";
        }
        String condition = simpleCondition();
        return random.nextInt(5) == 0 ? "{\"$not\": " + condition + '}' : condition;
    }

    private String simpleCondition()
    {
        String isNot = random.nextBoolean() ? "" : "n";
        switch (random.nextInt(17))
        {
            case 0:
            case 1:
                return of(anyPath(), "{\"" + anyOf("$exists", "$exists", "$hasValue") + "\": " + anyOf("true", "false", "false") + '}');
            case 2:
                return of(anyOf(INTS, true), "{\"" + anyOf("$eq", "$ne", "$lt", "$lte", "$gt", "$gte") + "\": " + number() + '}');
            case 3:
                return of(anyOf(INTS, true), "{\"$" + isNot + "in\": [" + number() + ", " + number() + "]}");
            case 4:
                return of(anyOf(TEXTS, true), "{\"" + anyOf("$eq", "$ne", "$lt", "$gte") + "\": " + json(anyOf(word(), word() + ' ' + word())) + '}');
            case 5:
                return of(anyOf(anyOf(TEXTS, true), "lt", "wf.k"), anyOf("{\"$like\": \"%" + anyOf("re", "x", "blue") + "%\"}", "{\"$like\": \"" + anyOf("r", "blu") + "%\"}", "{\"$regexp\": \".*" + word() + ".*\"}", "{\"$fuzzy\": \"rad\"}"));
            case 6:
                return of(anyOf(INT_LISTS, true), anyOf("{\"$size\": " + (1 + random.nextInt(3)) + '}', "{\"$all\": [" + number() + ", " + number() + "]}", "{\"$elemMatch\": {\"$gt\": " + number() + ", \"$lt\": 3}}", number(),
                                                  "{\"$ne\": " + number() + '}', "{\"$gt\": " + number() + '}', "{\"$nin\": [" + number() + "]}"));
            case 7:
                return of(anyOf(INT_LISTS, true), anyOf(list(), "{\"$ne\": " + list() + '}', "{\"$in\": [" + list() + ", " + list() + "]}"));
            case 8:
                if (random.nextInt(3) == 0)
                    return of(anyOf(OBJECT_LISTS, true), "{\"$elemMatch\": {\"" + anyOf("$eq\": " + map(), "$in\": [" + map() + ", " + map() + ']').replace('\'', '"') + "}}");
                return of(anyOf(OBJECTS, true), anyOf(map(), "{\"$ne\": " + map() + '}', "{\"$in\": [" + map() + ", " + map() + "]}").replace('\'', '"'));
            case 13:
                String nullable = anyPath();
                String value = OTHERS.containsKey(nullable) ? OTHERS.get(nullable)[1][0] : anyOf("1", "\"red\"");
                return of(nullable, anyOf("null", "{\"$ne\": null}", "{\"$" + isNot + "in\": [null, " + value + "]}"));
            case 14:
            case 15:
            case 16:
                String path = anyOf(PATHS_OF_OTHERS, true);
                String[] literals = OTHERS.get(path)[1];
                String literal = literals[random.nextInt(literals.length)];
                return of(path, anyOf("{\"" + anyOf("$eq", "$ne", "$lt", "$lte", "$gt", "$gte") + "\": " + literal + '}', "{\"$" + isNot + "in\": [" + literal + ", " + literals[0] + "]}"));
            case 9:
                return of("p", "{\"$geoWithin\": {\"box\": {\"southwest\": {\"lat\": 0, \"lon\": 0}, \"northeast\": {\"lat\": 2, \"lon\": 2}}}}");
            case 10:
                String phrase = json(anyOf(word() + ' ' + word(), word() + ' ' + word() + ' ' + word()));
                return of(anyPaths(), "{\"$phrase\": " + anyOf(phrase, phrase, "{\"query\": " + phrase + ", \"slop\": " + (1 + random.nextInt(2)) + '}') + '}');
            case 11:
                return of(anyPaths(), "{\"$match\": " + anyOf("{\"like\": \"%e%\"}", "{\"regex\": \"" + word() + "|green\"}", someWords()) + '}');
            default:
                return of(anyPaths(), "{\"$match\": " + words(null, false) + '}');
        }
    }

    private static String of(String path, String operand)
    {
        return "{\"" + path + "\": " + operand + '}';
    }

    private String anyOf(String[] paths, boolean isPath)
    {
        String path = paths[random.nextInt(paths.length)];
        for (int tries = 0; columnsUsed != null && !columnsUsed.contains(path.split("\\.")[0]) && tries < 200; tries++)
            path = paths[random.nextInt(paths.length)];
        return path;
    }

    @SafeVarargs
    private <T> T anyOf(T... values)
    {
        return values[random.nextInt(values.length)];
    }
}
