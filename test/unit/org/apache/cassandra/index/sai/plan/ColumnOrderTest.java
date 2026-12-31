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
package org.apache.cassandra.index.sai.plan;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

public class ColumnOrderTest extends SAITester
{
    private static final int LIMIT = 9;

    @Test
    public void testNumbers() throws Throwable
    {
        testOrder("tinyint", "-128", "-1", "0", "1", "127");
        testOrder("smallint", "-32768", "-129", "-1", "0", "1", "255", "256", "32767");
        testOrder("int", "-2147483648", "-65536", "-1", "0", "1", "255", "256", "2147483647");
        testOrder("bigint", "-9223372036854775808", "-4294967296", "-1", "0", "1", "63", "64", "127", "128", "4294967296", "9223372036854775807");
        testOrder("float", "-Infinity", "-1.5", "-0.0", "0.0", "1.0E-40", "1.5", "2.5", "Infinity", "NaN");
        testOrder("double", "-Infinity", "-1.5", "-0.0", "0.0", "1.0E-310", "1.5", "2.5", "Infinity", "NaN");
    }

    @Test
    public void testTimes() throws Throwable
    {
        testOrder("timestamp", "-9223372036854775808", "-1", "0", "1", "1700000000000", "9223372036854775807");
        testOrder("date", "'-5877641-06-23'", "'1969-12-31'", "'1970-01-01'", "'2026-12-31'");
        testOrder("time", "'00:00:00'", "'00:00:00.000000001'", "'12:00:00'", "'23:59:59.999999999'");
        testOrder("timeuuid", "00000000-0000-1000-8000-000000000000", "00000001-0000-1000-8000-000000000000", "00000000-0001-1000-8000-000000000000",
                  "00000000-0000-1001-8000-000000000000", "00000000-0000-1000-8000-0000000000ff");
    }

    @Test
    public void testOtherTypes() throws Throwable
    {
        testOrder("boolean", "false", "true");
        testOrder("uuid", "00000000-0000-1000-8000-000000000000", "00000001-0000-1000-8000-000000000000", "00000000-0000-4000-8000-000000000000",
                  "ffffffff-ffff-4fff-bfff-ffffffffffff", "00000000-0000-4000-8000-0000000000ff");
        testOrder("ascii", "''", "' '", "'a'", "'a b'", "'ab'", "'b'");
    }

    @Test
    public void testTexts() throws Throwable
    {
        String[] texts = { "''", "'\0'", "'a'", "'a\0'", "'a\0b'", "'a\u0001'", "'ab'", "'aba'", "'b'", "'\u00e4'", "'\uffff'", "'\ud83d\ude00'" };
        testOrder("text", texts);
    }

    @Test
    public void testNormalizedTexts() throws Throwable
    {
        testOrderOf("text", "NORMALIZED(v)", " WITH OPTIONS = {'case_sensitive': 'false', 'normalize': 'true'}", "'B'", "'a'", "'A'", "'ab'", "'AB'", "'e\u0301'", "'\u00c9'", "''", "'\u00df'");
    }

    @Test
    public void testRowsWithoutPlace() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k) VALUES (0)");
        execute("INSERT INTO %s (k, v) VALUES (1, ?)", ByteBufferUtil.EMPTY_BYTE_BUFFER);
        execute("INSERT INTO %s (k, v) VALUES (2, 2)");
        execute("DELETE v FROM %s WHERE k = 2");
        execute("INSERT INTO %s (k, v) VALUES (3, 3) USING TTL 100");

        ReadCommand command = parseReadCommand("SELECT * FROM %s ORDER BY v LIMIT 10");
        ColumnOrder order = Orderer.from(getCurrentColumnFamilyStore().indexManager, command.rowFilter()).columnOrder();
        assertThat(places(order, command.nowInSec())).hasSize(1);
        assertThat(places(order, command.nowInSec() + 1000)).isEmpty();
    }

    private void testOrder(String type, String... values) throws Throwable
    {
        testOrderOf(type, "v", "", values);
    }

    /**
     * Inserts each value for two rows, in an sstable and in the memtable.
     */
    private void testOrderOf(String type, String ordering, String options, String... values) throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v " + type + ", PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c DESC)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + options);
        disableCompaction();
        for (int i = 0; i < 2 * values.length; i++)
        {
            if (i == values.length)
                flush();
            execute("INSERT INTO %s (k, c, v) VALUES (" + i % 3 + ", " + i + ", " + values[i % values.length] + ')');
        }

        AbstractType<?> valueType = getCurrentColumnFamilyStore().metadata().getColumn(ByteBufferUtil.bytes("v")).type;
        for (String direction : new String[]{ " ASC", " DESC" })
        {
            String query = "SELECT * FROM %s ORDER BY " + ordering + direction + " LIMIT ";
            ReadCommand command = parseReadCommand(query + LIMIT);
            Orderer orderer = Orderer.from(getCurrentColumnFamilyStore().indexManager, command.rowFilter());
            ColumnOrder order = orderer.columnOrder();
            List<SortedPlace> places = places(order, command.nowInSec());
            places.sort(SortedPlace.comparator(false));

            for (int limit : new int[]{ LIMIT, 2 * values.length })
            {
                // rows with equal values can come in any order, and so can those of which the limit leaves some out
                UntypedResultSet rows = execute(query + limit);
                assertThat(sortValues(valueType, orderer, rows)).as(type + direction + " LIMIT " + limit)
                                                              .isEqualTo(places.stream().limit(limit).map(place -> toString(valueType, order.value(place))).collect(Collectors.toList()));
            }
        }
    }

    private static List<String> sortValues(AbstractType<?> type, Orderer orderer, UntypedResultSet rows)
    {
        List<String> values = new ArrayList<>();
        for (UntypedResultSet.Row row : rows)
            values.add(toString(type, orderer.context.sortKey(row.getBytes("v"))));
        return values;
    }

    private static String toString(AbstractType<?> type, ByteBuffer value)
    {
        return ByteBufferUtil.bytesToHex(value) + ' ' + type.getString(value);
    }

    private List<SortedPlace> places(ColumnOrder order, long nowInSec)
    {
        List<SortedPlace> places = new ArrayList<>();
        for (FilteredPartition partition : Util.getAll(parseReadCommand("SELECT * FROM %s")))
        {
            for (RowIterator rows = partition.rowIterator(); rows.hasNext();)
            {
                Row row = rows.next();
                SortedPlace place = order.place(RowKey.of(partition.partitionKey(), row.clustering(), partition.metadata().comparator), row, nowInSec);
                if (place != null)
                    places.add(place);
            }
        }
        return places;
    }
}
