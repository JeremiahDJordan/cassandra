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

import org.junit.Test;

import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.utils.IndexTermType;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

/**
 * Tests that frozen values (tuples, UDTs, frozen collections) and map entries holding decimals or varints are found by
 * queries on an equal value with another serialization (2.5 and 2.50, 3 and {@code 0x0003}), as filtering finds them.
 */
public class NestedTypeEquivalencyTest extends SAITester
{
    @Test
    public void testFrozenValues() throws Throwable
    {
        String udt = createType("CREATE TYPE %s (d decimal, i int)");
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, " +
                    "fd frozen<list<decimal>>, fv frozen<list<varint>>, " +
                    "fm frozen<map<decimal, int>>, fn frozen<list<frozen<set<decimal>>>>, " +
                    "t frozen<tuple<decimal, int>>, u frozen<" + udt + ">, s set<frozen<tuple<decimal, int>>>)");
        for (String target : new String[]{ "FULL(fd)", "FULL(fv)", "FULL(fm)", "FULL(fn)", "t", "u", "s" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + target + ") USING 'StorageAttachedIndex'");
        disableCompaction();

        execute("INSERT INTO %s (pk, fd, fv, fm, fn, t, u, s) " +
                "VALUES (1, [2.5], [3], {2.5: 1}, [{2.5}], (2.5, 1), {d: 2.5, i: 1}, {(2.5, 1)})");
        flush();
        execute("INSERT INTO %s (pk, fd, fv, fm, fn, t, u, s) " +
                "VALUES (2, [2.50], [blobAsVarint(0x0003)], {2.50: 1}, [{2.50}], (2.50, 1), {d: 2.50, i: 1}, {(2.50, 1)})");
        execute("INSERT INTO %s (pk, fd, fv, fm, fn, t, u, s) " +
                "VALUES (3, [100], [4], {100: 1}, [{100}], (100, 1), {d: 100, i: 1}, {(100, 1)})");
        execute("INSERT INTO %s (pk, fd, fv, fm, fn, t, u, s) " +
                "VALUES (4, [1E+2], [blobAsVarint(0x0004)], {1E+2: 1}, [{1E+2}], (1E+2, 1), {d: 1E+2, i: 1}, {(1E+2, 1)})");

        String[][] queries = { { "fd = [2.5]", "fd = [2.500]", "fd = [100.0]" },
                               { "fv = [3]", "fv = [blobAsVarint(0x0003)]", "fv = [blobAsVarint(0x00000004)]" },
                               { "fm = {2.5: 1}", "fm = {2.50: 1}", "fm = {100: 1}" },
                               { "fn = [{2.5}]", "fn = [{2.50}]", "fn = [{1E+2}]" },
                               { "t = (2.5, 1)", "t = (2.50, 1)", "t = (100, 1)" },
                               { "u = {d: 2.5, i: 1}", "u = {d: 2.50, i: 1}", "u = {d: 1E+2, i: 1}" },
                               { "s CONTAINS (2.5, 1)", "s CONTAINS (2.50, 1)", "s CONTAINS (100, 1)" } };
        assertQueries(queries);
    }

    @Test
    public void testMapEntries() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, md map<int, decimal>, mv map<int, varint>, " +
                    "mk map<decimal, int>, mf map<frozen<tuple<decimal, int>>, int>, mt map<int, frozen<tuple<decimal, int>>>)");
        for (String target : new String[]{ "ENTRIES(md)", "ENTRIES(mv)", "ENTRIES(mk)", "ENTRIES(mf)", "VALUES(mt)" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + target + ") USING 'StorageAttachedIndex'");
        disableCompaction();

        execute("INSERT INTO %s (pk, md, mv, mk, mf, mt) VALUES (1, {7: 2.5}, {7: 3}, {2.5: 7}, {(2.5, 1): 7}, {7: (2.5, 1)})");
        flush();
        execute("INSERT INTO %s (pk, md, mv, mk, mf, mt) " +
                "VALUES (2, {7: 2.50}, {7: blobAsVarint(0x0003)}, {2.50: 7}, {(2.50, 1): 7}, {7: (2.50, 1)})");
        execute("INSERT INTO %s (pk, md, mv, mk, mf, mt) VALUES (3, {7: 100}, {7: 4}, {100: 7}, {(100, 1): 7}, {7: (100, 1)})");
        execute("INSERT INTO %s (pk, md, mv, mk, mf, mt) " +
                "VALUES (4, {7: 1E+2}, {7: blobAsVarint(0x0004)}, {1E+2: 7}, {(1E+2, 1): 7}, {7: (1E+2, 1)})");

        String[][] queries = { { "md[7] = 2.5", "md[7] = 2.50", "md[7] = 100" },
                               { "mv[7] = 3", "mv[7] = blobAsVarint(0x0003)", "mv[7] = blobAsVarint(0x00000004)" },
                               { "mk[2.5] = 7", "mk[2.500] = 7", "mk[1E+2] = 7" },
                               { "mf[(2.5, 1)] = 7", "mf[(2.50, 1)] = 7", "mf[(100.0, 1)] = 7" },
                               { "mt CONTAINS (2.5, 1)", "mt CONTAINS (2.50, 1)", "mt CONTAINS (100, 1)" } };
        assertQueries(queries);
    }

    @Test
    public void testFrozenMapEntries() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, fd frozen<map<int, decimal>>, fv frozen<map<int, varint>>, " +
                    "fk frozen<map<decimal, int>>, ft frozen<map<frozen<tuple<decimal, int>>, int>>)");
        for (String target : new String[]{ "ENTRIES(fd)", "ENTRIES(fv)", "ENTRIES(fk)", "ENTRIES(ft)" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + target + ") USING 'StorageAttachedIndex'");
        disableCompaction();

        execute("INSERT INTO %s (pk, fd, fv, fk, ft) VALUES (1, {7: 2.5}, {7: 3}, {2.5: 7}, {(2.5, 1): 7})");
        flush();
        execute("INSERT INTO %s (pk, fd, fv, fk, ft) VALUES (2, {7: 2.50}, {7: blobAsVarint(0x0003)}, {2.50: 7}, {(2.50, 1): 7})");
        execute("INSERT INTO %s (pk, fd, fv, fk, ft) VALUES (3, {7: 100}, {7: 4}, {100: 7}, {(100, 1): 7})");
        execute("INSERT INTO %s (pk, fd, fv, fk, ft) VALUES (4, {7: 1E+2}, {7: blobAsVarint(0x0004)}, {1E+2: 7}, {(1E+2, 1): 7})");

        String[][] queries = { { "fd[7] = 2.5", "fd[7] = 2.50", "fd[7] = 100" },
                               { "fv[7] = 3", "fv[7] = blobAsVarint(0x0003)", "fv[7] = blobAsVarint(0x00000004)" },
                               { "fk[2.5] = 7", "fk[2.500] = 7", "fk[1E+2] = 7" },
                               { "ft[(2.5, 1)] = 7", "ft[(2.50, 1)] = 7", "ft[(100.0, 1)] = 7" } };
        assertQueries(queries);
    }

    /**
     * Indexes written by earlier versions hold the values as written: queries find only the values written as the
     * query value or in canonical form, until compaction indexes them all in canonical form.
     */
    @Test
    public void testIndexesWrittenAsWritten() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, fd frozen<list<decimal>>, t frozen<tuple<decimal, int>>, " +
                    "md map<int, decimal>, fe frozen<map<int, decimal>>)");
        for (String target : new String[]{ "FULL(fd)", "t", "ENTRIES(md)", "ENTRIES(fe)" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + target + ") USING 'StorageAttachedIndex'");
        disableCompaction();

        Injection asWritten = Injections.newCustom("as_written_terms")
                                        .add(InvokePointBuilder.newInvokePoint().onClass(IndexTermType.class).onMethod("canonicalize"))
                                        .add(ActionBuilder.newActionBuilder().actions().doReturn("$1"))
                                        .build();
        Injections.inject(asWritten);
        execute("INSERT INTO %s (pk, fd, t, md, fe) VALUES (1, [2.5], (2.5, 1), {7: 2.5}, {7: 2.5})");
        flush();
        execute("INSERT INTO %s (pk, fd, t, md, fe) VALUES (2, [100], (100, 1), {7: 100}, {7: 100})");
        flush();
        asWritten.disable();
        execute("INSERT INTO %s (pk, fd, t, md, fe) VALUES (3, [2.50], (2.50, 1), {7: 2.50}, {7: 2.50})");

        String[][] queries = { { "fd = [2.5]", "fd = [2.50]", "fd = [100]" },
                               { "t = (2.5, 1)", "t = (2.50, 1)", "t = (100, 1)" },
                               { "md[7] = 2.5", "md[7] = 2.50", "md[7] = 100" },
                               { "fe[7] = 2.5", "fe[7] = 2.50", "fe[7] = 100" } };
        beforeAndAfterFlush(() -> {
            for (String[] query : queries)
            {
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE " + query[0]), row(1), row(3));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE " + query[1]), row(3));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE " + query[2]), row(2));
            }
        });

        compact();
        for (String[] query : queries)
        {
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE " + query[0]), row(1), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE " + query[1]), row(1), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE " + query[2]), row(2));
        }
    }

    /**
     * Each query has the rows 1 and 2 for its first two restrictions, and the rows 3 and 4 for the third one, from the
     * memtable, from SSTables and after a compaction.
     */
    private void assertQueries(String[][] queries) throws Throwable
    {
        CheckedFunction check = () -> {
            for (String[] query : queries)
            {
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE " + query[0]), row(1), row(2));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE " + query[1]), row(1), row(2));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE " + query[2]), row(3), row(4));
            }
        };
        beforeAndAfterFlush(check);
        compact();
        check.apply();
    }
}
