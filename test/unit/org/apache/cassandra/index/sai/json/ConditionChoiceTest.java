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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.JsonSAITester;
import org.apache.cassandra.index.json.text.FilterCache;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A row is of a tenant and has two of 1000 groups.
 */
public class ConditionChoiceTest extends JsonSAITester
{
    private static final int ROWS = 20_000;
    /** More than half of the rows have one of them, and half of them are in no row. */
    private static final String MANY_GROUPS = groups(-500, 500);
    private static final String GROUPS_OF_NOBODY = groups(5000, 5500);

    private String index;

    private static String groups(int from, int to)
    {
        return "\"groups\": {\"$in\": [" + IntStream.range(from, to).mapToObj(String::valueOf).collect(Collectors.joining(", ")) + "]}";
    }

    /** The rows of a condition that comes again are kept, and nothing is left to choose then. */
    @BeforeClass
    public static void keepNoRows()
    {
        FilterCache.instance.setCapacity(0);
    }

    @Before
    public void createRows()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
    }

    private void write(int from, int to)
    {
        for (int i = from; i < to; i++)
        {
            // those of the tenant are all without the first groups
            boolean isOfTenant = i % 10 == 0;
            int group = isOfTenant ? 900 + i % 100 : i * 7919 % 1000;
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i,
                    "{\"tenant\": " + (isOfTenant ? 1 : 2) + ", \"created\": " + i + ", \"groups\": [" + group + ", " + (isOfTenant ? group : (group + 500) % 1000) + "]}");
        }
    }

    @After
    public void chooseAsUsual()
    {
        ConditionChoice.readsWithoutIndex = -1;
    }

    private interface Check
    {
        void of(ConditionChoice choice) throws IOException;
    }

    private void withChoice(String filter, int wanted, Check check) throws IOException
    {
        withChoice(filter, wanted, ConditionChoice.Read.IN_ORDER, check);
    }

    private void withChoice(String filter, int wanted, ConditionChoice.Read read, Check check) throws IOException
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndex ofTable = (JsonIndex) table.indexManager.getIndexByName(index);
        JsonExpression expression = ofTable.customExpressionFor(table.metadata(), ByteBufferUtil.bytes("{\"filter\": " + filter + '}'));
        JsonIndexGroup group = (JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next();
        List<SegmentCondition> conditions = FilterConditions.of(expression.query().filter(), Set.of(), steps -> {});
        try (JsonIndexView view = group.view(DataRange.allData(table.getPartitioner()).keyRange()))
        {
            check.of(new ConditionChoice(view, conditions, wanted, read, steps -> {}));
        }
    }

    @Test
    public void testManyValuesThatManyRowsHave() throws Exception
    {
        write(0, ROWS);
        // in memory, on disk, and both
        for (int i = 0; i < 3; i++)
        {
            withChoice('{' + MANY_GROUPS + '}', 5, choice -> {
                assertThat(choice.lookedUp()).isEmpty();
                assertThat(choice.reads(10)).isBetween(12, 25);
                int reads = 0;
                while (!choice.read())
                    reads++;
                // not more than the index costs
                assertThat(reads).isBetween(10, 100_000);
                assertThat(choice.lookedUp()).hasSize(1);
                assertThat(choice.reads(10)).isEqualTo(10);
                assertThat(choice.read()).isFalse();
            });
            // these need most of the rows
            withChoice('{' + MANY_GROUPS + '}', Integer.MAX_VALUE, choice -> assertThat(choice.lookedUp()).hasSize(1));
            withChoice('{' + GROUPS_OF_NOBODY + '}', 10, choice -> assertThat(choice.lookedUp()).hasSize(1));
            withChoice("{\"tenant\": 1}", 10, choice -> assertThat(choice.lookedUp()).hasSize(1));
            if (i == 0)
                flush();
            else
                write(0, ROWS / 2);
        }
    }

    /**
     * Half of the rows have one of the values, and few have any of the others.
     */
    @Test
    public void testOneValueThatManyRowsHave() throws Exception
    {
        for (int i = 0; i < ROWS; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"groups\": [" + (i % 2 == 0 ? "7, " : "") + (1000 + i) + "]}");
        for (int i = 0; i < 2; i++)
        {
            for (int first : new int[]{ -490, -200, 7 })
            {
                withChoice('{' + groups(first, first + 500) + '}', 5, choice -> {
                    assertThat(choice.lookedUp()).isEmpty();
                    assertThat(choice.reads(10)).isBetween(18, 22);
                });
            }
            flush();
        }
    }

    /**
     * The estimate says that every other row of the tenant matches, but only the last one does.
     */
    @Test
    public void testRowsThatDontMatchInARow()
    {
        write(0, ROWS);
        execute("INSERT INTO %s (id, doc) VALUES ('last', '{\"tenant\": 1, \"created\": 1000000, \"groups\": [1, 2]}')");
        for (int i = 0; i < 2; i++)
        {
            for (int pageSize : new int[]{ 1, 20, 5000 })
            {
                assertThat(ids("{\"filter\": {\"tenant\": 1, " + MANY_GROUPS + "}, \"sort\": {\"created\": 1}}", pageSize)).containsExactly("last");
                assertThat(ids("{\"filter\": {\"tenant\": 1, " + MANY_GROUPS + "}}", pageSize)).containsExactly("last");
            }
            flush();
        }
    }

    /**
     * Pages with the index from the start, from the middle on and without it have the same rows.
     */
    @Test
    public void testPagesWithAndWithoutTheIndex()
    {
        write(0, 3000);
        flush();
        write(2000, 5000);
        for (String sort : new String[]{ "", ", \"sort\": {\"created\": 1}", ", \"sort\": {\"created\": -1}" })
        {
            String expression = "{\"filter\": {" + MANY_GROUPS + '}' + sort + '}';
            ConditionChoice.readsWithoutIndex = -1;
            List<String> expected = ids(expression, 5000);
            assertThat(expected).hasSizeGreaterThan(1000).doesNotHaveDuplicates();
            for (long reads : new long[]{ 0, 1, 31, 32, 33, 100, 1700, Long.MAX_VALUE })
            {
                ConditionChoice.readsWithoutIndex = reads;
                for (int pageSize : reads == 33 ? new int[]{ 10, 100, 5000 } : new int[]{ 100, 5000 })
                    assertThat(ids(expression, pageSize)).as("%s, %d reads, pages of %d", sort, reads, pageSize).isEqualTo(expected);
            }
        }
    }

    /**
     * Nearly all names have the characters of the pattern in another order. The documents refuse some rows, then the strings are looked up.
     */
    @Test
    public void testPatternWhoseCandidatesDontMatch()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'pattern_paths': 'name'}");
        Set<String> expected = new HashSet<>();
        Set<String> expectedOfTenant = new HashSet<>();
        for (int i = 0; i < 4000; i++)
        {
            boolean isMatch = i % 500 == 77;
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"name\": \"" + (isMatch ? i + "abcd" : "abc" + i + "bcd") + "\", \"tenant\": " + i % 2 + '}');
            if (isMatch)
                expected.add("k" + i);
            if (isMatch && i % 2 == 1)
                expectedOfTenant.add("k" + i);
            if (i == 1999)
                flush();
        }
        flush();
        String filter = "{\"filter\": {\"name\": {\"$like\": \"%abcd%\"}}}";
        String ofTenant = "{\"filter\": {\"tenant\": 1, \"name\": {\"$like\": \"%abcd%\"}}}";
        // to look up all strings takes 4 million, and to read all rows 20 million
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 7_000_000))
        {
            for (int pageSize : new int[]{ 1, 3, 20, 5000 })
            {
                assertThat(ids(filter, pageSize)).as("pages of %d", pageSize).containsExactlyInAnyOrderElementsOf(expected);
                assertThat(ids(ofTenant, pageSize)).as("pages of %d", pageSize).containsExactlyInAnyOrderElementsOf(expectedOfTenant);
            }
        }
    }

    /**
     * The search goes on with the strings from any row on.
     */
    @Test
    public void testPagesWithAndWithoutTheStringsOfAPattern()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'pattern_paths': 'name'}");
        for (int percent : new int[]{ 2, 50, 98 })
        {
            Set<String> expected = new HashSet<>();
            for (int i = 0; i < 1500; i++)
            {
                boolean isMatch = i * 37 % 100 < percent;
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"name\": \"" + (isMatch ? i + "abcd" : "abc" + i + "bcd") + "\"}");
                if (isMatch)
                    expected.add("k" + i);
                if (i == 700)
                    flush();
            }
            for (int pageSize : new int[]{ 1, 7, 50, 120, 5000 })
                assertThat(ids("{\"filter\": {\"name\": {\"$like\": \"%abcd%\"}}}", pageSize)).as("%d%%, pages of %d", percent, pageSize).containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    /**
     * All rows have an element in the range, and the documents refuse those that have it at another position. A search goes on with the range from any row on.
     */
    @Test
    public void testPagesWithAndWithoutARangeInArrays() throws Exception
    {
        int rows = 6000;
        String wide = "{\"items.&1.n\": {\"$gt\": 3}}";
        for (int percent : new int[]{ 2, 30 })
        {
            createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
            Set<String> expected = new HashSet<>();
            for (int i = 0; i < rows; i++)
            {
                boolean isMatch = i * 37 % 100 < percent;
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"n\": [5, 1], \"m\": [[7], [7, 1]], \"items\": [{\"n\": 5}, {\"n\": " + (isMatch ? 4 : 1) + ", \"k\": " + i + "}]}");
                if (isMatch)
                    expected.add("k" + i);
                if (i == 700)
                    flush();
            }
            for (int pageSize : new int[]{ 1, 50, 5000 })
            {
                assertThat(ids("{\"filter\": " + wide + '}', pageSize)).as("%d%%, pages of %d", percent, pageSize).containsExactlyInAnyOrderElementsOf(expected);
                assertThat(ids("{\"filter\": " + wide + ", \"sort\": {\"n.0\": 1}}", pageSize)).as("%d%%, sorted, pages of %d", percent, pageSize).containsExactlyInAnyOrderElementsOf(expected);
            }
            flush();
        }
        for (ConditionChoice.Read read : ConditionChoice.Read.values())
        {
            for (String range : new String[]{ wide, "{\"n.&1\": {\"$gt\": 0}}", "{\"m.&1.&1\": {\"$gt\": 0}}" })
            {
                withChoice(range, 1, read, choice -> {
                    assertThat(choice.looksUpAll()).as("%s, %s", read, range).isFalse();
                    int reads = 0;
                    while (!choice.looksUpAll())
                    {
                        choice.read();
                        reads++;
                    }
                    assertThat(reads).as("%s, %s", read, range).isLessThan(rows / 100);
                });
            }
            // to collect these takes less than to read the rows of a page, or needn't be done
            for (String other : new String[]{ "{\"items.&1.k\": {\"$gt\": " + (rows - 10) + "}}", "{\"items.&0.n\": {\"$gt\": 3}}", "{\"n\": {\"$elemMatch\": {\"$gt\": 3}}}" })
                withChoice(other, 1, read, choice -> assertThat(choice.looksUpAll()).as("%s, %s", read, other).isTrue());
            withChoice(wide, 100, read, choice -> assertThat(choice.looksUpAll()).as("%s", read).isTrue());
        }
    }

    private List<String> ids(String expression, int pageSize)
    {
        List<String> ids = new ArrayList<>();
        // a % is one of a format otherwise
        for (UntypedResultSet.Row row : searchRows("SELECT id FROM %s WHERE expr(" + index + ", '" + expression.replace("%", "%%") + "')", pageSize))
            ids.add(row.getString("id"));
        return ids;
    }
}
