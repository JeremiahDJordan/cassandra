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

package org.apache.cassandra.db;

import java.util.List;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.metrics.ClearableHistogram;

import static java.util.Arrays.asList;
import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertTrue;

public class SinglePartitionReadCommandCQLTest extends ReadCommandCQLTester<SinglePartitionReadCommand>
{
    @After
    public void deleteInjections()
    {
        Injections.deleteAll();
    }

    @Test
    public void partitionLevelDeletionTest()
    {
        createTable("CREATE TABLE %s (bucket_id TEXT,name TEXT,data TEXT,PRIMARY KEY (bucket_id, name))");
        execute("insert into %s (bucket_id, name, data) values ('8772618c9009cf8f5a5e0c18', 'test', 'hello')");
        flush();
        execute("insert into %s (bucket_id, name, data) values ('8772618c9009cf8f5a5e0c19', 'test2', 'hello');");
        execute("delete from %s where bucket_id = '8772618c9009cf8f5a5e0c18'");
        flush();
        UntypedResultSet res = execute("select * from %s where bucket_id = '8772618c9009cf8f5a5e0c18' and name = 'test'");
        assertTrue(res.isEmpty());
    }

    @Test
    public void testNamesReadOfOneSSTable() throws Throwable
    {
        // 20 rows with a static column, rows 5 to 7 deleted by a range tombstone and row 12 by a row tombstone
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c))");
        for (int c = 0; c < 20; c++)
            execute("INSERT INTO %s (k, c, s, v) VALUES (0, ?, 1, ?)", c, c);
        execute("DELETE FROM %s WHERE k = 0 AND c >= 5 AND c < 8");
        execute("DELETE FROM %s WHERE k = 0 AND c = 12");
        flush();
        Injections.Counter onlySSTable = Injections.newCounter("only_sstable")
                                                   .add(newInvokePoint().onClass(SinglePartitionReadCommand.class)
                                                                        .onMethod("onlySSTableInTimestampOrder"))
                                                   .build();
        Injections.inject(onlySSTable);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        ((ClearableHistogram) cfs.metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram()).clear();

        String names = "SELECT c, s, v FROM %s WHERE k = 0 AND c IN (1, 4, 5, 7, 8, 12, 13, 25)";
        Object[][] forward = { row(1, 1, 1), row(4, 1, 4), row(8, 1, 8), row(13, 1, 13) };
        Object[][] reversed = { row(13, 1, 13), row(8, 1, 8), row(4, 1, 4), row(1, 1, 1) };

        assertRows(execute(names), forward);
        assertRows(execute(names + " ORDER BY c DESC"), reversed);
        assertRows(execute("SELECT s FROM %s WHERE k = 0 AND c IN (5, 6, 8)"), row(1));
        assertEmpty(execute("SELECT c, v FROM %s WHERE k = 0 AND c IN (5, 6, 12)"));
        assertThat(onlySSTable.get()).isEqualTo(4);
        assertThat(cfs.metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram().getCount()).isEqualTo(4);

        // a partition of the sstable without any of the selected rows or tombstones
        execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 1)");
        execute("INSERT INTO %s (k, c, v) VALUES (1, 5, 5)");
        flush();
        ((ClearableHistogram) cfs.metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram()).clear();
        assertEmpty(execute("SELECT c, v FROM %s WHERE k = 1 AND c IN (2, 4)"));
        assertThat(onlySSTable.get()).isEqualTo(5);
        assertThat(cfs.metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram().getCount()).isEqualTo(1);
    }

    @Test
    public void testNamesReadOfSeveralSSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c, v) VALUES (0, 1, 1)");
        flush();
        execute("INSERT INTO %s (k, c, v) VALUES (0, 2, 2)");
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        ((ClearableHistogram) cfs.metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram()).clear();

        assertRows(execute("SELECT c, v FROM %s WHERE k = 0 AND c IN (1, 2)"), row(1, 1), row(2, 2));
        assertEmpty(execute("SELECT c, v FROM %s WHERE k = 0 AND c IN (3, 4)"));
        assertThat(cfs.metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram().getCount()).isEqualTo(2);
    }

    @Test
    public void testToCQLString()
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");

        assertToCQLString("SELECT * FROM %s WHERE k = 0", "SELECT * FROM %s WHERE k = 0 ALLOW FILTERING", "SELECT * FROM %s WHERE k = ? ALLOW FILTERING");

        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c = 0", "SELECT * FROM %s WHERE k = 0 AND c = 0 ALLOW FILTERING", "SELECT * FROM %s WHERE k = ? AND c = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND (c) = (0)", "SELECT * FROM %s WHERE k = 0 AND c = 0 ALLOW FILTERING", "SELECT * FROM %s WHERE k = ? AND c = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c > 0", "SELECT * FROM %s WHERE k = 0 AND c > 0 ALLOW FILTERING", "SELECT * FROM %s WHERE k = ? AND c > ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c < 0", "SELECT * FROM %s WHERE k = 0 AND c < 0 ALLOW FILTERING", "SELECT * FROM %s WHERE k = ? AND c < ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c >= 0", "SELECT * FROM %s WHERE k = 0 AND c >= 0 ALLOW FILTERING", "SELECT * FROM %s WHERE k = ? AND c >= ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c <= 0", "SELECT * FROM %s WHERE k = 0 AND c <= 0 ALLOW FILTERING", "SELECT * FROM %s WHERE k = ? AND c <= ? ALLOW FILTERING");

        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE k = 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE k = ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c = 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE k = 0 AND c = 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE k = ? AND c = ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c > 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE k = 0 AND c > 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE k = ? AND c > ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c < 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE k = 0 AND c < 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE k = ? AND c < ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c >= 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE k = 0 AND c >= 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE k = ? AND c >= ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c <= 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE k = 0 AND c <= 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE k = ? AND c <= ? AND v = ? ALLOW FILTERING");

        // test with IN restriction on partition key
        assertToCQLString("SELECT * FROM %s WHERE k IN (0) ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k IN (0, 1) ALLOW FILTERING",
                          asList("SELECT * FROM %s WHERE k = 0 ALLOW FILTERING",
                                 "SELECT * FROM %s WHERE k = 1 ALLOW FILTERING"),
                          asList("SELECT * FROM %s WHERE k = ? ALLOW FILTERING",
                                 "SELECT * FROM %s WHERE k = ? ALLOW FILTERING"));
        assertToCQLString("SELECT * FROM %s WHERE k IN (0, 1) AND v = 1 ALLOW FILTERING",
                          asList("SELECT * FROM %s WHERE k = 0 AND v = 1 ALLOW FILTERING",
                                 "SELECT * FROM %s WHERE k = 1 AND v = 1 ALLOW FILTERING"),
                          asList("SELECT * FROM %s WHERE k = ? AND v = ? ALLOW FILTERING",
                                 "SELECT * FROM %s WHERE k = ? AND v = ? ALLOW FILTERING"));
        assertToCQLString("SELECT * FROM %s WHERE k IN (0, 1) AND c = 1 ALLOW FILTERING",
                          asList("SELECT * FROM %s WHERE k = 0 AND c = 1 ALLOW FILTERING",
                                 "SELECT * FROM %s WHERE k = 1 AND c = 1 ALLOW FILTERING"),
                          asList("SELECT * FROM %s WHERE k = ? AND c = ? ALLOW FILTERING",
                                 "SELECT * FROM %s WHERE k = ? AND c = ? ALLOW FILTERING"));

        // test with a secondary index
        createIndex("CREATE INDEX ON %s(v)");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND  v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c = 0 AND v = 0 ",
                          "SELECT * FROM %s WHERE k = 0 AND c = 0 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c = ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c > 0 AND v = 0 ",
                          "SELECT * FROM %s WHERE k = 0 AND c > 0 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c > ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c < 0 AND v = 0 ",
                          "SELECT * FROM %s WHERE k = 0 AND c < 0 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c < ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c >= 0 AND v = 0 ",
                          "SELECT * FROM %s WHERE k = 0 AND c >= 0 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c >= ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c <= 0 AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND c <= 0 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c <= ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c IN (0) AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND c = 0 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c = ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c IN (0, 1) AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND c IN (0, 1) AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c IN (?, ?) AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c = 0 AND v = 0 ",
                          "SELECT * FROM %s WHERE k = 0 AND c = 0 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c = ? AND v = ? ALLOW FILTERING");

        // test clustering-based ORDER BY
        createTable("CREATE TABLE %s (k int, c1 int, c2 int, PRIMARY KEY (k, c1, c2))");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 ORDER BY c1",
                          "SELECT * FROM %s WHERE k = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 ORDER BY c1 ASC",
                          "SELECT * FROM %s WHERE k = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 ORDER BY c1 ASC, c2 ASC",
                          "SELECT * FROM %s WHERE k = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 ORDER BY c1 DESC",
                          "SELECT * FROM %s WHERE k = 0 ORDER BY c1 DESC, c2 DESC ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? ORDER BY c1 DESC, c2 DESC ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 ORDER BY c1 DESC, c2 DESC",
                          "SELECT * FROM %s WHERE k = 0 ORDER BY c1 DESC, c2 DESC ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? ORDER BY c1 DESC, c2 DESC ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 > 0 ORDER BY c1",
                          "SELECT * FROM %s WHERE k = 0 AND c1 > 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c1 > ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 > 0 ORDER BY c1 ASC",
                          "SELECT * FROM %s WHERE k = 0 AND c1 > 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c1 > ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 > 0 ORDER BY c1 ASC, c2 ASC",
                          "SELECT * FROM %s WHERE k = 0 AND c1 > 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c1 > ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 > 0 ORDER BY c1 DESC",
                          "SELECT * FROM %s WHERE k = 0 AND c1 > 0 ORDER BY c1 DESC, c2 DESC ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c1 > ? ORDER BY c1 DESC, c2 DESC ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 > 0 ORDER BY c1 DESC, c2 DESC",
                          "SELECT * FROM %s WHERE k = 0 AND c1 > 0 ORDER BY c1 DESC, c2 DESC ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c1 > ? ORDER BY c1 DESC, c2 DESC ALLOW FILTERING");

        // test with multi-column partition key (without index to test SinglePartitionReadCommand directly)
        createTable("CREATE TABLE %s (k1 int, k2 int, c int, v int, PRIMARY KEY ((k1, k2), c))");
        assertToCQLString("SELECT * FROM %s WHERE k1 = 1 AND k2 = 2",
                          "SELECT * FROM %s WHERE k1 = 1 AND k2 = 2 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k1 = ? AND k2 = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k1 = 1 AND k2 = 2 AND c = 3",
                          "SELECT * FROM %s WHERE k1 = 1 AND k2 = 2 AND c = 3 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k1 = ? AND k2 = ? AND c = ? ALLOW FILTERING");

        // test with multi-column partition key and index
        createIndex("CREATE INDEX ON %s(v)");
        assertToCQLString("SELECT * FROM %s WHERE k1 = 1 AND k2 = 2 AND v = 1",
                          "SELECT * FROM %s WHERE k1 = 1 AND k2 = 2 AND v = 1 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k1 = ? AND k2 = ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k1 = 1 AND k2 = 2 AND c = 3 AND v = 1",
                          "SELECT * FROM %s WHERE k1 = 1 AND k2 = 2 AND c = 3 AND v = 1 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k1 = ? AND k2 = ? AND c = ? AND v = ? ALLOW FILTERING");

        // test generic index-based ORDER BY
        createTable("CREATE TABLE %s (k int, c int, n int, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex'");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 ORDER BY n LIMIT 10",
                          "SELECT * FROM %s WHERE k = 0 ORDER BY n ASC LIMIT 10 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? ORDER BY n ASC LIMIT 10 ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c = 0 ORDER BY n LIMIT 10",
                          "SELECT * FROM %s WHERE k = 0 AND c = 0 ORDER BY n ASC LIMIT 10 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c = ? ORDER BY n ASC LIMIT 10 ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c IN (0, 1) ORDER BY n LIMIT 10",
                          "SELECT * FROM %s WHERE k = 0 AND c IN (0, 1) ORDER BY n ASC LIMIT 10 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c IN (?, ?) ORDER BY n ASC LIMIT 10 ALLOW FILTERING");

        // test with index and multi-column clustering
        createTable("CREATE TABLE %s (k int, c1 int, c2 int,v int, PRIMARY KEY (k, c1, c2))");
        createIndex("CREATE INDEX ON %s(v)");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 = 1 AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND c1 = 1 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c1 = ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 > 1 AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND c1 > 1 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c1 > ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 < 1 AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND c1 < 1 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c1 < ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 >= 1 AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND c1 >= 1 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c1 >= ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 <= 1 AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND c1 <= 1 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c1 <= ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 = 1 AND c2 = 2 AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND (c1, c2) = (1, 2) AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND (c1, c2) = (?, ?) AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 = 1 AND c2 > 2 AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND c1 = 1 AND c2 > 2 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c1 = ? AND c2 > ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 = 1 AND c2 < 2 AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND c1 = 1 AND c2 < 2 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c1 = ? AND c2 < ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 = 1 AND c2 >= 2 AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND c1 = 1 AND c2 >= 2 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c1 = ? AND c2 >= ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND c1 = 1 AND c2 <= 2 AND v = 0",
                          "SELECT * FROM %s WHERE k = 0 AND c1 = 1 AND c2 <= 2 AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE k = ? AND c1 = ? AND c2 <= ? AND v = ? ALLOW FILTERING");

        // test literals
        createTable("CREATE TABLE %s (k text, c text, m map<text, text>, PRIMARY KEY (k, c))");
        assertToCQLString("SELECT m['key'] FROM %s WHERE k = 'k' AND m['key'] = 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE k = 'k' AND m['key'] = 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE k = ? AND m[?] = ? ALLOW FILTERING");
        assertToCQLString("SELECT m['key'] FROM %s WHERE k = 'k' AND c = 'c' AND m['key'] = 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE k = 'k' AND c = 'c' AND m['key'] = 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE k = ? AND c = ? AND m[?] = ? ALLOW FILTERING");
        assertToCQLString("SELECT m['key'] FROM %s WHERE k = 'k' AND c > 'c' AND m['key'] > 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE k = 'k' AND c > 'c' AND m['key'] > 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE k = ? AND c > ? AND m[?] > ? ALLOW FILTERING");
        assertToCQLString("SELECT m['key'] FROM %s WHERE k = 'k' AND c < 'c' AND m['key'] < 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE k = 'k' AND c < 'c' AND m['key'] < 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE k = ? AND c < ? AND m[?] < ? ALLOW FILTERING");
        assertToCQLString("SELECT m['key'] FROM %s WHERE k = 'k' AND c >= 'c' AND m['key'] >= 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE k = 'k' AND c >= 'c' AND m['key'] >= 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE k = ? AND c >= ? AND m[?] >= ? ALLOW FILTERING");
        assertToCQLString("SELECT m['key'] FROM %s WHERE k = 'k' AND c <= 'c' AND m['key'] <= 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE k = 'k' AND c <= 'c' AND m['key'] <= 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE k = ? AND c <= ? AND m[?] <= ? ALLOW FILTERING");

        // test with quoted identifiers
        createKeyspace("CREATE KEYSPACE \"K\" WITH replication={ 'class' : 'SimpleStrategy', 'replication_factor' : 1 }");
        createTable("CREATE TABLE \"K\".\"T\" (\"K\" int, \"C\" int, \"S\" int static, \"V\" int, PRIMARY KEY(\"K\", \"C\"))");
        assertToCQLString("SELECT * FROM \"K\".\"T\" WHERE \"K\" = 0",
                          "SELECT * FROM \"K\".\"T\" WHERE \"K\" = 0 ALLOW FILTERING",
                          "SELECT * FROM \"K\".\"T\" WHERE \"K\" = ? ALLOW FILTERING");
        assertToCQLString("SELECT \"K\" FROM \"K\".\"T\" WHERE \"K\" = 0",
                          "SELECT * FROM \"K\".\"T\" WHERE \"K\" = 0 ALLOW FILTERING",
                          "SELECT * FROM \"K\".\"T\" WHERE \"K\" = ? ALLOW FILTERING");
        assertToCQLString("SELECT \"S\" FROM \"K\".\"T\" WHERE \"K\" = 0",
                          "SELECT \"S\" FROM \"K\".\"T\" WHERE \"K\" = 0 ALLOW FILTERING",
                          "SELECT \"S\" FROM \"K\".\"T\" WHERE \"K\" = ? ALLOW FILTERING");
        assertToCQLString("SELECT \"V\" FROM \"K\".\"T\" WHERE \"K\" = 0",
                          "SELECT \"V\" FROM \"K\".\"T\" WHERE \"K\" = 0 ALLOW FILTERING",
                          "SELECT \"V\" FROM \"K\".\"T\" WHERE \"K\" = ? ALLOW FILTERING");
        assertToCQLString("SELECT \"K\", \"C\", \"S\", \"V\" FROM \"K\".\"T\" WHERE \"K\" = 0",
                          "SELECT \"S\", \"V\" FROM \"K\".\"T\" WHERE \"K\" = 0 ALLOW FILTERING",
                          "SELECT \"S\", \"V\" FROM \"K\".\"T\" WHERE \"K\" = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM \"K\".\"T\" WHERE \"K\" = 0 AND \"C\" = 1",
                          "SELECT * FROM \"K\".\"T\" WHERE \"K\" = 0 AND \"C\" = 1 ALLOW FILTERING",
                          "SELECT * FROM \"K\".\"T\" WHERE \"K\" = ? AND \"C\" = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM \"K\".\"T\" WHERE \"K\" = 0 AND \"C\" > 1 AND \"C\" <= 2",
                          "SELECT * FROM \"K\".\"T\" WHERE \"K\" = 0 AND \"C\" > 1 AND \"C\" <= 2 ALLOW FILTERING",
                          "SELECT * FROM \"K\".\"T\" WHERE \"K\" = ? AND \"C\" > ? AND \"C\" <= ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM \"K\".\"T\" WHERE \"K\" = 0 ORDER BY \"C\" DESC",
                          "SELECT * FROM \"K\".\"T\" WHERE \"K\" = 0 ORDER BY \"C\" DESC ALLOW FILTERING",
                          "SELECT * FROM \"K\".\"T\" WHERE \"K\" = ? ORDER BY \"C\" DESC ALLOW FILTERING");
        assertToCQLString("SELECT * FROM \"K\".\"T\" WHERE \"K\" = 0 AND \"C\" = 1 ORDER BY \"C\" DESC",
                          "SELECT * FROM \"K\".\"T\" WHERE \"K\" = 0 AND \"C\" = 1 ORDER BY \"C\" DESC ALLOW FILTERING",
                          "SELECT * FROM \"K\".\"T\" WHERE \"K\" = ? AND \"C\" = ? ORDER BY \"C\" DESC ALLOW FILTERING");

        // optimizer options
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX idx ON %s(v) USING 'StorageAttachedIndex'");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND v = 0 WITH optimizer_options = {'intersection_clause_limit': '1'}",
                          "SELECT * FROM %s WHERE k = 0 AND v = 0 ALLOW FILTERING WITH optimizer_options = {'intersection_clause_limit': 1}",
                          "SELECT * FROM %s WHERE k = ? AND v = ? ALLOW FILTERING WITH optimizer_options = {'intersection_clause_limit': 1}");
        assertToCQLString("SELECT * FROM %s WHERE k = 0 AND v = 0 WITH optimizer_options = {'query_optimization_level': '0', 'intersection_clause_limit': '2', 'use_term_statistics': 'true', 'hybrid_sort_order': 'filter_then_sort'}",
                          "SELECT * FROM %s WHERE k = 0 AND v = 0 ALLOW FILTERING WITH optimizer_options = {'query_optimization_level': 0, 'intersection_clause_limit': 2, 'use_term_statistics': true, 'hybrid_sort_order': 'FILTER_THEN_SORT'}",
                          "SELECT * FROM %s WHERE k = ? AND v = ? ALLOW FILTERING WITH optimizer_options = {'query_optimization_level': 0, 'intersection_clause_limit': 2, 'use_term_statistics': true, 'hybrid_sort_order': 'FILTER_THEN_SORT'}");
    }

    @Override
    protected List<SinglePartitionReadCommand> parseCommands(String query)
    {
        return parseReadCommandGroup(query).queries;
    }
}
