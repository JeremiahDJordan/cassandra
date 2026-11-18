/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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

import com.datastax.driver.core.Row;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.index.sai.SAITester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class CompositePartitionKeyIndexTest extends SAITester
{
    @Before
    public void createTableAndIndex()
    {
        createTable("CREATE TABLE %s (pk1 int, pk2 text, val int, PRIMARY KEY((pk1, pk2)))");
        createIndex("CREATE CUSTOM INDEX ON %s(pk1) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(pk2) USING 'StorageAttachedIndex'");

        disableCompaction();
    }

    private void insertData1()
    {
        execute("INSERT INTO %s (pk1, pk2, val) VALUES (1, '1', 1)");
        execute("INSERT INTO %s (pk1, pk2, val) VALUES (2, '2', 2)");
        execute("INSERT INTO %s (pk1, pk2, val) VALUES (3, '3', 3)");
    }

    private void insertData2()
    {
        execute("INSERT INTO %s (pk1, pk2, val) VALUES (4, '4', 4)");
        execute("INSERT INTO %s (pk1, pk2, val) VALUES (5, '5', 5)");
        execute("INSERT INTO %s (pk1, pk2, val) VALUES (6, '6', 6)");
    }

    @Test
    public void queryFromMemtable()
    {
        insertData1();
        insertData2();
        runQueries();
    }

    @Test
    public void queryFromSingleSSTable()
    {
        insertData1();
        insertData2();
        flush();
        runQueries();
    }

    @Test
    public void queryFromMultipleSSTables()
    {
        insertData1();
        flush();
        insertData2();
        flush();
        runQueries();
    }

    @Test
    public void queryFromMemtableAndSSTables()
    {
        insertData1();
        flush();
        insertData2();
        runQueries();
    }

    @Test
    public void queryFromCompactedSSTable()
    {
        insertData1();
        flush();
        insertData2();
        flush();
        compact();
        runQueries();
    }

    /**
     * A flushed row whose only cell is in a dropped column is gone, but its index key remains until compaction. Reading
     * one key at a time, that row starts its partition, and the partition's later rows are returned.
     */
    @Test
    public void testDroppedColumnOnlyRowWithPageSizeOne() throws Throwable
    {
        createTableWithDroppedColumnOnlyRow(1);
        assertRowsNet(executeNetWithPaging("SELECT * FROM %s WHERE pk0 = 1", 1), row(1, 1, 1, "a"), row(1, 1, 0, "a"));
    }

    @Test
    public void testDroppedColumnOnlyRowWithPageSizeOneMultiplePartitions() throws Throwable
    {
        createTableWithDroppedColumnOnlyRow(1, 2);
        List<String> rows = new ArrayList<>();
        for (Row row : executeNetWithPaging("SELECT pk1, ck, v0 FROM %s WHERE pk0 = 1", 1))
            rows.add(row.getInt("pk1") + ":" + row.getInt("ck") + ':' + row.getString("v0"));
        assertThat(rows).containsExactlyInAnyOrder("1:1:a", "1:0:a", "2:1:a", "2:0:a");
    }

    private void createTableWithDroppedColumnOnlyRow(int... pk1s)
    {
        createTable("CREATE TABLE %s (pk0 int, pk1 int, ck int, v0 text, v1 text, PRIMARY KEY ((pk0, pk1), ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(pk0) USING 'StorageAttachedIndex'");
        for (int pk1 : pk1s)
        {
            execute("INSERT INTO %s (pk0, pk1, ck, v0, v1) VALUES (1, ?, 0, 'a', 'b')", pk1);
            execute("INSERT INTO %s (pk0, pk1, ck, v0, v1) VALUES (1, ?, 1, 'a', 'b')", pk1);
            execute("UPDATE %s SET v1 = 'x' WHERE pk0 = 1 AND pk1 = ? AND ck = 1000", pk1);
        }
        flush();
        alterTable("ALTER TABLE %s DROP v1");
    }

    private Object[] expectedRow(int index) {
        return row(index, Integer.toString(index), index);
    }

    private void runQueries()
    {
        assertRowsIgnoringOrder(execute("SELECT * FROM %s WHERE pk1 = 2"),
                expectedRow(2));

        assertRowsIgnoringOrder(execute("SELECT * FROM %s WHERE pk1 > 1"),
                expectedRow(2),
                expectedRow(3),
                expectedRow(4),
                expectedRow(5),
                expectedRow(6));

        assertRowsIgnoringOrder(execute("SELECT * FROM %s WHERE pk1 >= 3"),
                expectedRow(3),
                expectedRow(4),
                expectedRow(5),
                expectedRow(6));

        assertRowsIgnoringOrder(execute("SELECT * FROM %s WHERE pk1 < 3"),
                expectedRow(1),
                expectedRow(2));

        assertRowsIgnoringOrder(execute("SELECT * FROM %s WHERE pk1 <= 3"),
                expectedRow(1),
                expectedRow(2),
                expectedRow(3));

        assertRowsIgnoringOrder(execute("SELECT * FROM %s WHERE pk2 = '2'"),
                expectedRow(2));

        assertRowsIgnoringOrder(execute("SELECT * FROM %s WHERE pk1 > 1 AND pk2 = '2'"),
                expectedRow(2));

        assertRowsIgnoringOrder(execute("SELECT * FROM %s WHERE pk1 = -1 AND pk2 = '2'"));

        assertThatThrownBy(()->execute("SELECT * FROM %s WHERE pk1 = -1 AND val = 2"))
                .hasMessageContaining("use ALLOW FILTERING");

    }

    /**
     * Filtering on a collection with an index on a partition key column.
     */
    @Test
    public void testFilterWithIndexForContains() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 int, v set<int>, PRIMARY KEY ((k1, k2)))");
        disableCompaction(KEYSPACE);
        createIndex("CREATE CUSTOM INDEX ON %s(k2) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (k1, k2, v) VALUES (?, ?, ?)", 0, 0, set(1, 2, 3));
        execute("INSERT INTO %s (k1, k2, v) VALUES (?, ?, ?)", 0, 1, set(2, 3, 4));
        execute("INSERT INTO %s (k1, k2, v) VALUES (?, ?, ?)", 1, 0, set(3, 4, 5));
        execute("INSERT INTO %s (k1, k2, v) VALUES (?, ?, ?)", 1, 1, set(4, 5, 6));

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT * FROM %s WHERE k2 = ?", 1),
                       row(0, 1, set(2, 3, 4)),
                       row(1, 1, set(4, 5, 6))
            );

            assertRows(execute("SELECT * FROM %s WHERE k2 = ? AND v CONTAINS ? ALLOW FILTERING", 1, 6),
                       row(1, 1, set(4, 5, 6))
            );

            assertEmpty(execute("SELECT * FROM %s WHERE k2 = ? AND v CONTAINS ? ALLOW FILTERING", 1, 7));
        });
    }
}
