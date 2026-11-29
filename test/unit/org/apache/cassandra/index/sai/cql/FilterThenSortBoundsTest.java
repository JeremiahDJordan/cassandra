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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.datastax.driver.core.exceptions.ReadTimeoutException;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;

import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that an ORDER BY query executed as filter-then-sort returns the same rows as sort-then-filter and stops
 * when the query times out while reading the candidate rows.
 */
public class FilterThenSortBoundsTest extends SAITester
{
    private static final int ROWS = 3000;
    private static final int LIMIT = 10;
    private static final String FILTER_THEN_SORT = " WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}";
    private static final String SORT_THEN_FILTER = " WITH optimizer_options = {'hybrid_sort_order': 'sort_then_filter'}";

    private static final int TIMEOUT = 2000;
    private static final int DELAY = TIMEOUT + (TIMEOUT / 2);

    private long defaultRangeTimeout;
    private long defaultReadTimeout;

    @Before
    public void setup()
    {
        defaultRangeTimeout = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.MILLISECONDS);
        defaultReadTimeout = DatabaseDescriptor.getReadRpcTimeout(TimeUnit.MILLISECONDS);

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, str_val text)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(str_val) USING 'StorageAttachedIndex'");
    }

    @After
    public void restoreDefaults()
    {
        Injections.deleteAll();
        DatabaseDescriptor.setRangeRpcTimeout(defaultRangeTimeout);
        DatabaseDescriptor.setReadRpcTimeout(defaultReadTimeout);
    }

    /** Half of the rows match {@code val = 0}; the first half of the table is flushed, the rest is in the memtable. */
    private void insertRows(boolean flushAll)
    {
        for (int i = 0; i < ROWS; i++)
        {
            execute("INSERT INTO %s (pk, val, str_val) VALUES (?, ?, ?)", i, i % 2, String.format("%06d", ROWS - i));
            if (i == ROWS / 2)
                flush();
        }
        if (flushAll)
            flush();
    }

    private Object[][] expectedRows(boolean ascending)
    {
        // str_val decreases with pk, and only even pks match
        List<Object[]> rows = new ArrayList<>();
        int lastEven = (ROWS - 1) & ~1;
        for (int i = 0; i < LIMIT; i++)
            rows.add(row(ascending ? lastEven - 2 * i : 2 * i));
        return rows.toArray(new Object[0][]);
    }

    @Test
    public void testFilterThenSortResults()
    {
        insertRows(false);

        String asc = "SELECT pk FROM %s WHERE val = 0 ORDER BY str_val ASC LIMIT " + LIMIT;
        String desc = "SELECT pk FROM %s WHERE val = 0 ORDER BY str_val DESC LIMIT " + LIMIT;

        assertRows(execute(asc + FILTER_THEN_SORT), expectedRows(true));
        assertRows(execute(desc + FILTER_THEN_SORT), expectedRows(false));
        assertRows(execute(asc + SORT_THEN_FILTER), expectedRows(true));
        assertRows(execute(desc + SORT_THEN_FILTER), expectedRows(false));

        // overwritten rows are ordered by their live value
        execute("UPDATE %s SET str_val = '000000' WHERE pk = 0");
        execute("UPDATE %s SET val = 1 WHERE pk = 2998");
        flush();
        // after these updates pk 2998, the first row, doesn't match, and pk 0 sorts first
        Object[][] expected = expectedRows(true);
        expected[0] = row(0);
        assertRows(execute(asc + FILTER_THEN_SORT), expected);
        assertRows(execute(asc + SORT_THEN_FILTER), expected);

        assertRows(execute("SELECT pk FROM %s WHERE val = 0 AND pk = 4 ORDER BY str_val ASC LIMIT " + LIMIT + FILTER_THEN_SORT),
                   row(4));
    }

    @Test
    public void testFilterThenSortWithDeletions()
    {
        // ten partitions of 250 rows, str_val decreasing with the primary key, val = 0 for even clustering keys, so
        // that each partition has more matching keys than a partition read batch
        createTable("CREATE TABLE %s (pk int, ck int, val int, str_val text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(str_val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        for (int pk = 0; pk < 10; pk++)
        {
            for (int ck = 0; ck < 250; ck++)
                execute("INSERT INTO %s (pk, ck, val, str_val) VALUES (?, ?, ?, ?)", pk, ck, ck % 2, String.format("%06d", 100000 - 250 * pk - ck));
            if (pk == 4)
                flush();
        }
        flush();

        // the 100th matching key of a partition is ck 198
        execute("UPDATE %s SET str_val = '000000' WHERE pk = 0 AND ck = 2");
        execute("DELETE FROM %s WHERE pk = 9 AND ck = 248");
        execute("DELETE FROM %s WHERE pk = 9 AND ck >= 190 AND ck < 210");
        flush();
        execute("DELETE FROM %s WHERE pk = 8");
        execute("UPDATE %s SET val = 1 WHERE pk = 9 AND ck = 188");
        execute("INSERT INTO %s (pk, ck, val, str_val) VALUES (7, 1, 0, '000001')");

        for (String order : new String[]{ FILTER_THEN_SORT, SORT_THEN_FILTER })
        {
            assertRows(execute("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY str_val ASC LIMIT 5" + order),
                       row(0, 2), row(7, 1), row(9, 246), row(9, 244), row(9, 242));
            assertRows(execute("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY str_val DESC LIMIT 5" + order),
                       row(0, 0), row(0, 4), row(0, 6), row(0, 8), row(0, 10));
            assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 9 AND val = 0 ORDER BY str_val ASC LIMIT 3" + order),
                       row(9, 246), row(9, 244), row(9, 242));
            assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 9 AND ck < 212 AND val = 0 ORDER BY str_val ASC LIMIT 3" + order),
                       row(9, 210), row(9, 186), row(9, 184));
            assertEmpty(execute("SELECT pk, ck FROM %s WHERE pk = 8 AND val = 0 ORDER BY str_val ASC LIMIT 3" + order));
        }
    }

    @Test
    public void testTimeoutWhileReadingRows() throws Throwable
    {
        insertRows(true);
        requireNetwork();
        DatabaseDescriptor.setRangeRpcTimeout(TIMEOUT);
        DatabaseDescriptor.setReadRpcTimeout(TIMEOUT);

        Injection delay = Injections.newPause("read_rows_delay", DELAY)
                                    .add(newInvokePoint().onClass(QueryController.class)
                                                         .onMethod("getPartition", "java.util.List", "org.apache.cassandra.db.ColumnFamilyStore$ViewFragment",
                                                                   "org.apache.cassandra.db.ReadExecutionController"))
                                    .build();
        Injections.Counter reads = Injections.newCounter("row_reads")
                                             .add(newInvokePoint().onClass(QueryController.class)
                                                                  .onMethod("getPartition", "java.util.List", "org.apache.cassandra.db.ColumnFamilyStore$ViewFragment",
                                                                            "org.apache.cassandra.db.ReadExecutionController"))
                                             .build();
        Injections.inject(delay, reads);

        assertThatThrownBy(() -> executeNet("SELECT pk FROM %s WHERE val = 0 ORDER BY str_val ASC LIMIT " + LIMIT + FILTER_THEN_SORT))
        .isInstanceOf(ReadTimeoutException.class);
        // the delayed read is followed by a timeout check that stops the query
        Util.spinAssertEquals(null, 1L, reads::get, 2 * DELAY, TimeUnit.MILLISECONDS);
        Thread.sleep(DELAY + 1000);
        assertThat(reads.get()).isEqualTo(1);
    }
}
