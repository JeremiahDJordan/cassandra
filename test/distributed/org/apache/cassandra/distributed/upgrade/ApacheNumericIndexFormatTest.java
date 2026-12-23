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


package org.apache.cassandra.distributed.upgrade;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.IntPredicate;

import org.junit.Test;

import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MINIMUM_POSTINGS_LEAVES;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_TEST_LAST_VALID_SEGMENTS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The numeric indexes of {@link ApacheIndexFormatTest}.
 */
public class ApacheNumericIndexFormatTest extends ApacheIndexFormatTestBase
{
    // the numeric types Apache indexes with a balanced tree, in two tables of fewer than 10 indexes each
    private static final String NUMBERS = "numbers";
    private static final String OTHERS = "others";
    // a bigint clustering column in descending order, which Apache indexes unreversed
    private static final String DESCENDING = "descending";
    private static final String[] NUMERIC_TABLES = { NUMBERS, OTHERS, DESCENDING };
    private static final Map<String, List<String>> NUMERIC_COLUMNS = Map.of(NUMBERS, List.of("i", "bi", "si", "ti", "vi", "d", "f"),
                                                                            OTHERS, List.of("db", "dt", "tm", "ts", "ip", "u"),
                                                                            DESCENDING, List.of("ck"));
    // enough for numeric segments of several leaf blocks of 1024 values, and posting lists of internal nodes
    private static final int NUMERIC_ROWS = 36000;
    private static final int NUMERIC_SEGMENT_ROWS = 10000;
    private static final int MIDDLE = NUMERIC_ROWS / 2;
    private static final int VARINT_AS_WRITTEN = 7;

    @Test
    public void testNumericIndexes() throws Throwable
    {
        // posting lists for the internal nodes with two leaves or more below them, rather than 64, here and on Apache
        try (WithProperties properties = new WithProperties().set(SAI_TEST_LAST_VALID_SEGMENTS, NUMERIC_SEGMENT_ROWS)
                                                             .set(SAI_MINIMUM_POSTINGS_LEAVES, 2))
        {
            Path files = writeInApacheFormat(ApacheNumericIndexFormatTest::createNumericSchema, node -> {
                for (int pk = 0; pk < NUMERIC_ROWS; pk++)
                {
                    for (String table : NUMERIC_TABLES)
                        node.executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, " + String.join(", ", NUMERIC_COLUMNS.get(table)) + ") " +
                                                          "VALUES (" + pk + ", " + String.join(", ", numericValues(table, pk)) + ')'));
                }
            }, NUMERIC_TABLES);

            loadOnApache(files, ApacheNumericIndexFormatTest::createNumericSchema, (cluster, node, tableDirs) -> checkNumericIndexes(node, files, tableDirs), NUMERIC_TABLES);
        }
    }

    private static void checkNumericIndexes(IInvokableInstance node, Path files, Map<String, Path> tableDirs) throws Throwable
    {
        // a value of each column, and ranges across several leaf blocks and segments
        int value = 21000;
        for (String table : NUMERIC_TABLES)
        {
            List<String> columns = NUMERIC_COLUMNS.get(table);
            List<String> values = numericValues(table, value);
            for (int c = 0; c < columns.size(); c++)
            {
                IntPredicate expected = columns.get(c).equals("ti") ? pk -> pk % 256 == value % 256 : pk -> pk == value;
                assertNumericRows(node, table, columns.get(c) + " = " + values.get(c), expected);
            }
        }
        assertNumericRows(node, NUMBERS, "i >= -10000 AND i < 10000", pk -> pk >= MIDDLE - 10000 && pk < MIDDLE + 10000);
        assertNumericRows(node, NUMBERS, "bi >= -5000000000000 AND bi < 7000000000000", pk -> pk >= MIDDLE - 5000 && pk < MIDDLE + 7000);
        assertNumericRows(node, NUMBERS, "si >= -17000 AND si <= 0", pk -> pk >= MIDDLE - 17000 && pk <= MIDDLE);
        assertNumericRows(node, NUMBERS, "ti >= 0 AND ti < 10", pk -> pk % 256 >= 128 && pk % 256 < 138);
        assertNumericRows(node, NUMBERS, "vi >= -50000000000000000000000000000 AND vi < 120000000000000000000000000000", pk -> pk >= MIDDLE - 5000 && pk < MIDDLE + 12000 || pk == VARINT_AS_WRITTEN);
        assertNumericRows(node, NUMBERS, "d >= -125.0 AND d < 32.5", pk -> pk >= MIDDLE - 12500 && pk < MIDDLE + 3250);
        assertNumericRows(node, NUMBERS, "f > -100.0 AND f < 100.0", pk -> pk >= MIDDLE - 100 && pk < MIDDLE + 100);
        assertNumericRows(node, OTHERS, "db >= -10000.0 AND db <= 2500.0", pk -> pk >= MIDDLE - 8000 && pk <= MIDDLE + 2000);
        assertNumericRows(node, OTHERS, "dt >= '2020-02-01' AND dt < '2021-01-01'", pk -> pk >= 31 && pk < 366);
        assertNumericRows(node, OTHERS, "tm >= '01:00:00' AND tm < '05:00:00'", pk -> pk >= 3600 && pk < 18000);
        assertNumericRows(node, OTHERS, "ts >= 5000000 AND ts < 29000000", pk -> pk >= 5000 && pk < 29000);
        assertNumericRows(node, OTHERS, "ip >= '10.0.10.0' AND ip < '10.0.100.0'", pk -> pk >= 10 * 256 && pk < 100 * 256);
        assertNumericRows(node, DESCENDING, "ck >= -100 AND ck < 50", pk -> pk >= MIDDLE - 100 && pk < MIDDLE + 50);

        for (String table : NUMERIC_TABLES)
        {
            List<String> indexes = new ArrayList<>();
            for (String column : NUMERIC_COLUMNS.get(table))
                indexes.add(table + '_' + column);
            assertRebuildWritesSameBytes(node, table, files.resolve(table), tableDirs.get(table), NUMERIC_SEGMENT_ROWS, indexes);
        }
    }

    private static void assertNumericRows(IInvokableInstance node, String table, String restriction, IntPredicate expected)
    {
        Object[][] rows = node.executeInternal(withKeyspace("SELECT pk FROM %s." + table + " WHERE " + restriction));
        assertThat(pks(rows)).as(restriction).containsExactlyInAnyOrderElementsOf(pks(NUMERIC_ROWS, expected));
    }

    /**
     * The values of the columns of {@code table} of the row {@code pk}, as CQL literals in the order of
     * {@link #NUMERIC_COLUMNS}.
     */
    private static List<String> numericValues(String table, int pk)
    {
        int n = pk - MIDDLE;
        if (table.equals(DESCENDING))
            return List.of(Integer.toString(n));
        if (table.equals(NUMBERS))
            return List.of(Integer.toString(n),
                           Long.toString(n * 1_000_000_000L),
                           Integer.toString(n),
                           Integer.toString(pk % 256 - 128),
                           // a varint with a redundant sign byte, which Apache indexes as written
                           pk == VARINT_AS_WRITTEN ? "blobAsVarint(0xff80)" : BigInteger.valueOf(n).multiply(BigInteger.TEN.pow(25)).toString(),
                           BigDecimal.valueOf(n, 2).toPlainString(),
                           Double.toString(n + 0.5));
        return List.of(Double.toString(n * 1.25),
                       "'" + LocalDate.of(2020, 1, 1).plusDays(pk) + "'",
                       "'" + LocalTime.ofSecondOfDay(pk).format(DateTimeFormatter.ISO_LOCAL_TIME) + "'",
                       Long.toString(pk * 1000L),
                       "'10.0." + pk / 256 + '.' + pk % 256 + "'",
                       new UUID(pk, pk).toString());
    }

    private static void createNumericSchema(Consumer<String> schemaChange)
    {
        schemaChange.accept(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
        schemaChange.accept(withKeyspace("CREATE TABLE %s.numbers (pk int PRIMARY KEY, i int, bi bigint, si smallint, ti tinyint, vi varint, d decimal, f float)"));
        schemaChange.accept(withKeyspace("CREATE TABLE %s.others (pk int PRIMARY KEY, db double, dt date, tm time, ts timestamp, ip inet, u uuid)"));
        schemaChange.accept(withKeyspace("CREATE TABLE %s.descending (pk int, ck bigint, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)"));
        for (String table : NUMERIC_TABLES)
        {
            for (String column : NUMERIC_COLUMNS.get(table))
                schemaChange.accept(withKeyspace("CREATE INDEX " + table + '_' + column + " ON %s." + table + " (" + column + ") USING 'sai'"));
        }
    }
}
