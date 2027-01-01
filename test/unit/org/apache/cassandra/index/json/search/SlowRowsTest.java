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

package org.apache.cassandra.index.json.search;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.json.ScanningJsonIndex;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Searches in a table whose rows take long to read.
 */
public class SlowRowsTest extends JsonCQLTester
{
    private String index;

    @Before
    public void setUpRows() throws Throwable
    {
        SlowRows.injectWithDelay();
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
    }

    @After
    public void deleteInjections()
    {
        Injections.deleteAll();
    }

    private void write(int i, int price, String tenant)
    {
        execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"price\": " + price + ", \"tenant\": \"" + tenant + "\", \"title\": \"shoe" + i % 50 + " " + "red ".repeat(1 + i % 5) + "\"}");
    }

    private List<String> ids(String expression, int limit)
    {
        List<String> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : executeSearch("SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "') LIMIT " + limit))
            ids.add(row.getString("id"));
        return ids;
    }

    private static List<String> keys(int from, int to)
    {
        return IntStream.range(from, to).mapToObj(i -> "k" + i).collect(Collectors.toList());
    }

    @Test
    public void testHits()
    {
        for (int i = 0; i < 100; i++)
            write(i, i, "a");
        ids("{\"sort\": {\"price\": 1}}", 1);
        SlowRows.forget();
        assertThat(ids("{\"sort\": {\"price\": 1}}", 25)).isEqualTo(keys(0, 25));
        assertThat(SlowRows.most()).isGreaterThan(1);
        assertThat(SlowRows.count()).isEqualTo(25);
    }

    /**
     * The index has two entries of each row, which is read once.
     */
    @Test
    public void testLimitOfStepsWithSeveralEntriesOfARow()
    {
        for (int i = 0; i < 100; i++)
            write(i, i, "a");
        ids("{\"sort\": {\"price\": 1}}", 1);
        SlowRows.forget();
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 30 * SearchSteps.ROW_READ))
        {
            assertThat(ids("{\"sort\": {\"price\": 1}}", 25)).isEqualTo(keys(0, 25));
        }
        assertThat(SlowRows.most()).isGreaterThan(1);
        assertThat(SlowRows.count()).isEqualTo(25);
    }

    /**
     * Only as many rows are read again as were refused.
     */
    @Test
    public void testHitsBesideReplacedDocuments()
    {
        for (int i = 0; i < 100; i++)
            write(i, i, "a");
        for (int i : new int[]{ 3, 7, 8 })
            write(i, 1000 + i, "a");
        ids("{\"sort\": {\"price\": 1}}", 1);
        List<String> expected = keys(0, 28);
        expected.removeAll(List.of("k3", "k7", "k8"));
        SlowRows.forget();
        ScanningJsonIndex.rejectedEntries.set(0);
        assertThat(ids("{\"sort\": {\"price\": 1}}", 25)).isEqualTo(expected);
        assertThat(SlowRows.most()).isGreaterThan(1);
        assertThat(SlowRows.count()).isEqualTo(28);
        assertThat(ScanningJsonIndex.rejectedEntries.get()).isGreaterThanOrEqualTo(3);
    }

    @Test
    public void testRowsOfANarrowFilter()
    {
        for (int i = 0; i < 60; i++)
            write(i, i, i < 50 ? "a" : "b");
        String search = "{\"filter\": {\"tenant\": \"a\"}, \"sort\": {\"$search\": {\"query\": \"shoe\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 5}}}";
        List<String> expected = ids(search, 40);
        assertThat(expected).hasSize(40);
        NarrowSearches.readRows();
        try
        {
            // the search in the lists ends with its first entry
            ScanningJsonIndex.wordsForAnEntry = 100;
            SlowRows.forget();
            assertThat(ids(search, 40)).isEqualTo(expected);
            // the candidates of the filter, and at most another read of each hit
            assertThat(SlowRows.count()).isBetween(50, 90);
            assertThat(SlowRows.most()).isGreaterThan(1);
        }
        finally
        {
            NarrowSearches.reset();
            ScanningJsonIndex.wordsForAnEntry = 0;
        }
    }

    @Test
    public void testStoppedPageDoesNotReadRows()
    {
        write(0, 0, "a");
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) searchCommand("SELECT * FROM %s WHERE expr(" + index + ", '{\"sort\": {\"price\": 1}}')");
        RowKey key = RowKey.of(getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes("k0")));
        SortedReadCommand read = SortedReadCommand.rows(command, List.of(key), 1000, 1);
        read.stop();
        assertThatThrownBy(() -> rows(read)).isInstanceOf(AbortedOperationException.class);
        assertThat(SlowRows.count()).isZero();
    }

    @Test
    public void testRowsByKey()
    {
        for (int i = 0; i < 40; i++)
            write(i, i, "a");
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) searchCommand("SELECT * FROM %s WHERE expr(" + index + ", '{\"sort\": {\"price\": 1}}')");
        List<RowKey> keys = new ArrayList<>();
        for (String id : keys(0, 40))
            keys.add(RowKey.of(getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes(id))));
        SlowRows.forget();
        assertThat(rows(SortedReadCommand.rows(command, keys, Long.MAX_VALUE, 1))).isEqualTo(40);
        assertThat(SlowRows.count()).isEqualTo(40);
        assertThat(SlowRows.most()).isGreaterThan(1);
    }

    private static int rows(SortedReadCommand read)
    {
        try (ReadExecutionController controller = read.executionController();
             UnfilteredPartitionIterator partitions = read.executeLocally(controller))
        {
            int rows = 0;
            for (; partitions.hasNext(); rows++)
                partitions.next().close();
            return rows;
        }
    }
}
