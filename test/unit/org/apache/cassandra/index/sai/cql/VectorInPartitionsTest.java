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

package org.apache.cassandra.index.sai.cql;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.PreparedStatement;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * ANN queries with IN on the partition key.
 */
public class VectorInPartitionsTest extends VectorTester
{
    private static final int PARTITIONS = 8;
    private static final int ROWS = 400;

    /** Used by injected code. */
    public static final AtomicInteger SEARCHES = new AtomicInteger();

    /** By number of the row, whose vector is [position, 1]. */
    private int[] positions;

    @Before
    public void searchEveryRow()
    {
        setMaxBruteForceRows(Integer.MAX_VALUE);
    }

    private static int partition(int row)
    {
        return row % PARTITIONS;
    }

    /** Some rows of each partition are in every sstable and in the memtable, and many vectors have been replaced. */
    private void writeRows()
    {
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        positions = IntStream.range(0, 2 * ROWS).toArray();
        for (int i = positions.length - 1; i > 0; i--)
        {
            int j = getRandom().nextIntBetween(0, i);
            int position = positions[i];
            positions[i] = positions[j];
            positions[j] = position;
        }
        for (int row = 0; row < ROWS; row++)
        {
            if (row % 3 == 0)
                writeRow(row, positions[ROWS + row]);
        }
        flush();
        for (int row = 0; row < ROWS; row++)
        {
            writeRow(row, positions[row]);
            if (row == ROWS / 2 || row == ROWS * 3 / 4)
                flush();
        }
    }

    private void writeRow(int row, int position)
    {
        execute("INSERT INTO %s (a, b, c, n, v) VALUES (1, ?, ?, ?, ?)", partition(row), row, row % 5, vector((float) position, 1f));
    }

    /** Of a vector at a quarter of the position, which is never as near to one row as to another if the position is odd. */
    private Object[][] nearest(int position, int limit, IntPredicate rows)
    {
        return IntStream.range(0, ROWS)
                        .filter(rows)
                        .boxed()
                        .sorted(Comparator.comparingInt(row -> Math.abs(4 * positions[row] - position)))
                        .limit(limit)
                        .map(row -> row(partition(row), row))
                        .toArray(Object[][]::new);
    }

    private void assertNearest(String restrictions, IntPredicate rows)
    {
        for (int limit : new int[]{ 1, 7, 60, ROWS })
        {
            int position = 4 * getRandom().nextIntBetween(0, 2 * ROWS) + 1;
            String query = "SELECT b, c FROM %s WHERE " + restrictions + " ORDER BY v ANN OF [" + position / 4.0 + ", 1] LIMIT " + limit;
            Object[][] expected = nearest(position, limit, rows);
            assertRows(execute(query), expected);
            assertRowsNet(executeNetWithPaging(query, 5), expected);
            assertRows(QueryProcessor.executeInternal(formatQuery(query)), expected);
        }
    }

    @Test
    public void testNearestOfSeveralPartitions()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, n int, v vector<float, 2>, PRIMARY KEY ((a, b), c))");
        writeRows();
        assertNearest("a = 1 AND b IN (3)", row -> partition(row) == 3);
        assertNearest("a = 1 AND b IN (5, 1, 6)", row -> Arrays.asList(1, 5, 6).contains(partition(row)));
        assertNearest("a = 1 AND b IN (5, 1, 5, 100)", row -> Arrays.asList(1, 5).contains(partition(row)));
        assertNearest("a = 1 AND b IN (1, 2) AND c < 150", row -> Arrays.asList(1, 2).contains(partition(row)) && row < 150);
        assertRows(execute("SELECT b, c FROM %s WHERE a = 1 AND b IN (100, 200) ORDER BY v ANN OF [1, 1] LIMIT 5"));
        assertRows(execute("SELECT b, c FROM %s WHERE a = 1 AND b IN () ORDER BY v ANN OF [1, 1] LIMIT 5"));

        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        assertNearest("a = 1 AND b IN (1, 2, 7) AND n = 4", row -> Arrays.asList(1, 2, 7).contains(partition(row)) && row % 5 == 4);
    }

    @Test
    public void testPerPartitionLimit()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, n int, v vector<float, 2>, PRIMARY KEY ((a, b), c))");
        writeRows();
        Object[][] expected = Arrays.stream(new int[]{ 2, 3, 4 })
                                    .mapToObj(partition -> nearest(1, 1, row -> partition(row) == partition)[0])
                                    .sorted(Comparator.comparingInt(row -> positions[(int) row[1]]))
                                    .toArray(Object[][]::new);
        assertRows(execute("SELECT b, c FROM %s WHERE a = 1 AND b IN (2, 3, 4) ORDER BY v ANN OF [0.25, 1] PER PARTITION LIMIT 1 LIMIT 10"), expected);
    }

    @Test
    public void testBoundValues()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, n int, v vector<float, 2>, PRIMARY KEY ((a, b), c))");
        writeRows();
        String query = "SELECT b, c FROM %s WHERE a = 1 AND b IN ? ORDER BY v ANN OF ? LIMIT ?";
        assertRows(execute(query, list(5, 1, 6), vector(100.25f, 1f), 20), nearest(401, 20, row -> Arrays.asList(1, 5, 6).contains(partition(row))));
        assertRows(execute(query, list(5, 1, 5, 5), vector(100.25f, 1f), 20), nearest(401, 20, row -> Arrays.asList(1, 5).contains(partition(row))));
        assertRows(execute(query, list(), vector(100.25f, 1f), 20));

        PreparedStatement prepared = sessionNet().prepare(formatQuery(query));
        for (int partition = 0; partition < 3; partition++)
        {
            int first = partition;
            BoundStatement bound = prepared.bind().setList(0, Arrays.asList(first, first + 4)).setBytesUnsafe(1, vectorBytes(100.25f, 1f)).setInt(2, 20);
            assertRowsNet(sessionNet().execute(bound), nearest(401, 20, row -> partition(row) % 4 == first));
        }
    }

    private static ByteBuffer vectorBytes(float x, float y)
    {
        ByteBuffer bytes = ByteBuffer.allocate(2 * Float.BYTES).putFloat(x).putFloat(y);
        bytes.flip();
        return bytes;
    }

    @Test
    public void testSelectedStaticColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, v vector<float, 2>, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        for (int k = 0; k < 4; k++)
        {
            execute("INSERT INTO %s (k, s) VALUES (?, ?)", k, 10 * k);
            for (int c = 0; c < 3; c++)
                execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", k, c, vector(4f * c + k, 1f));
        }
        beforeAndAfterFlush(() -> {
            String query = "SELECT k, c, s FROM %s WHERE k IN (1, 3) ORDER BY v ANN OF [0, 1] LIMIT 4";
            Object[][] expected = { row(1, 0, 10), row(3, 0, 30), row(1, 1, 10), row(3, 1, 30) };
            assertRows(execute(query), expected);
            assertRows(QueryProcessor.executeInternal(formatQuery(query)), expected);
        });
    }

    @Test
    public void testPartitionWithStaticRowOnly() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s vector<float, 2> static, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        execute("INSERT INTO %s (k, s) VALUES (1, [2, 1])");
        execute("INSERT INTO %s (k, c, s) VALUES (2, 1, [3, 1])");
        execute("INSERT INTO %s (k, c) VALUES (2, 2)");
        execute("INSERT INTO %s (k, c, s) VALUES (3, 1, [1, 1])");
        execute("INSERT INTO %s (k, c, s) VALUES (4, 1, [1, 1])");
        beforeAndAfterFlush(() -> {
            String query = "SELECT k, c FROM %s WHERE k IN (1, 2, 3) ORDER BY s ANN OF [1, 1] LIMIT 10";
            Object[][] expected = { row(3, 1), row(1, null), row(2, 1), row(2, 2) };
            assertRows(execute(query), expected);
            assertRows(QueryProcessor.executeInternal(formatQuery(query)), expected);
        });
    }

    /**
     * A search that fails in a later partition doesn't keep what those of the earlier ones have read.
     */
    @Test
    public void testFailureInLaterPartition() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, n int, v vector<float, 2>, PRIMARY KEY ((a, b), c))");
        writeRows();
        flush();
        StorageAttachedIndex index = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(currentIndex());
        List<SSTableIndex> sstableIndexes = new ArrayList<>(index.getIndexContext().getView().getIndexes());
        assertThat(sstableIndexes).isNotEmpty();
        SEARCHES.set(0);
        Injection failure = Injections.newCustom("fail_third_search")
                                      .add(newInvokePoint().onClass(StorageAttachedIndexSearcher.class).onMethod("search").atEntry())
                                      .add(ActionBuilder.newActionBuilder()
                                                        .conditions()
                                                        .when(VectorInPartitionsTest.class.getName() + ".SEARCHES.incrementAndGet() == 3")
                                                        .actions()
                                                        .doAction("throw new org.apache.cassandra.index.sai.utils.AbortedOperationException();"))
                                      .build();
        Injections.inject(failure);
        try
        {
            assertThatThrownBy(() -> QueryProcessor.executeInternal(formatQuery("SELECT b, c FROM %s WHERE a = 1 AND b IN (1, 2, 3, 4) ORDER BY v ANN OF [1, 1] LIMIT 5")))
                .isInstanceOf(AbortedOperationException.class);
        }
        finally
        {
            Injections.deleteAll();
        }
        assertThat(SEARCHES.get()).isEqualTo(3);
        // the index can only let go of its files when no search has them
        dropIndex("DROP INDEX %s." + currentIndex());
        await().atMost(1, TimeUnit.MINUTES).untilAsserted(() -> assertThat(sstableIndexes).allMatch(SSTableIndex::isReleased));
    }

    @Test
    public void testSizeWarning() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, n int, v vector<float, 2>)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        for (int k = 0; k < 3; k++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, vector((float) k, 1f));

        boolean isEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        DataStorageSpec.LongBytesBound threshold = DatabaseDescriptor.getCoordinatorReadSizeWarnThreshold();
        DatabaseDescriptor.setReadThresholdsEnabled(true);
        DatabaseDescriptor.setCoordinatorReadSizeWarnThreshold(new DataStorageSpec.LongBytesBound(1));
        try
        {
            List<String> warnings = executeNet("SELECT k FROM %s WHERE k IN (1, 2) ORDER BY v ANN OF [1, 1] LIMIT 5").getExecutionInfo().getWarnings();
            IPartitioner partitioner = getCurrentColumnFamilyStore().getPartitioner();
            assertThat(warnings).hasSize(1);
            assertThat(warnings.get(0)).contains(partitioner.getToken(ByteBufferUtil.bytes(1)).toString(), partitioner.getToken(ByteBufferUtil.bytes(2)).toString());
        }
        finally
        {
            DatabaseDescriptor.setCoordinatorReadSizeWarnThreshold(threshold);
            DatabaseDescriptor.setReadThresholdsEnabled(isEnabled);
        }
    }

    @Test
    public void testOnlyOrderByAnn()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, n int, v vector<float, 2>)");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, n, v) VALUES (1, 1, [1, 1])");
        assertRows(execute("SELECT k FROM %s WHERE k IN (1, 2) ORDER BY v ANN OF [1, 1] LIMIT 5"), row(1));
        assertInvalidMessage(StatementRestrictions.INDEX_WITH_IN_ON_PK_MESSAGE, "SELECT k FROM %s WHERE k IN (1, 2) ORDER BY n LIMIT 5");
    }
}
