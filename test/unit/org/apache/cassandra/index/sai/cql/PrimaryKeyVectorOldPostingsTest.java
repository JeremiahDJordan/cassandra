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

import java.util.Collection;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runners.Parameterized;

import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.vector.VectorPostings;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

/**
 * An index on a vector in a partition key column, in an sstable whose postings have, for a partition, the key of its
 * static row alone or the keys of its rows alone, as earlier releases flushed them.
 */
public class PrimaryKeyVectorOldPostingsTest extends SAITester.Versioned
{
    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data()
    {
        return List.of(new Object[]{ Version.EC }, new Object[]{ Version.GA });
    }

    // the postings of earlier releases: a row key and the key of the static row of its partition are the same key
    private final Injection oldPostings = Injections.newCustom("old_vector_postings")
                                                    .add(InvokePointBuilder.newInvokePoint().onClass(VectorPostings.class).onMethod("isSameKey").atEntry())
                                                    .add(ActionBuilder.newActionBuilder().actions().doReturn("$1.equals($2)"))
                                                    .build();

    @Before
    public void setUp() throws Throwable
    {
        Injections.inject(oldPostings);
        oldPostings.disable();
    }

    @After
    public void tearDown()
    {
        Injections.deleteAll();
    }

    @Test
    public void testIndexFlushedWithOldPostings() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 vector<float, 2>, c int, s int static, r int, PRIMARY KEY ((k1, k2), c))");
        createIndex("CREATE CUSTOM INDEX ON %s(k2) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        createIndex("CREATE CUSTOM INDEX ON %s(r) USING 'StorageAttachedIndex'");
        disableCompaction();

        oldPostings.enable();
        // 1: the static row, then the rows (the key of the static row alone); 2: rows only; 3: the rows, then the
        // static row (the keys of the rows alone)
        execute("INSERT INTO %s (k1, k2, s) VALUES (1, [1, 0], 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 1, 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 2, 2)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (2, [1, 0.1], 1, 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (3, [1, 0.2], 1, 1)");
        execute("INSERT INTO %s (k1, k2, s) VALUES (3, [1, 0.2], 1)");
        flush();
        oldPostings.disable();

        String select = "SELECT k1, c FROM %s ";
        String ann = "ORDER BY k2 ANN OF [1, 0] ";
        assertRows(execute(select + ann + "LIMIT 10"), row(1, 1), row(1, 2), row(2, 1), row(3, 1));
        assertRows(execute(select + ann + "LIMIT 2"), row(1, 1), row(1, 2));
        assertRows(execute(select + "WHERE r = 1 " + ann + "LIMIT 10"), row(1, 1), row(2, 1), row(3, 1));
        assertRows(execute(select + ann + "PER PARTITION LIMIT 1 LIMIT 10"), row(1, 1), row(2, 1), row(3, 1));

        // a deleted row, a row written since, and a partition left with its static row alone
        execute("DELETE FROM %s WHERE k1 = 1 AND k2 = [1, 0] AND c = 1");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 3, 3)");
        execute("DELETE FROM %s WHERE k1 = 3 AND k2 = [1, 0.2] AND c = 1");
        beforeAndAfterFlush(() -> assertRows(execute(select + ann + "LIMIT 10"), row(1, 2), row(1, 3), row(2, 1), row(3, null)));

        // without its static column, the table still has the key of the static row alone for row c = 2 of partition 1
        execute("ALTER TABLE %s DROP s");
        assertRows(execute(select + "WHERE r = 2 " + ann + "LIMIT 10" + FILTER_THEN_SORT), row(1, 2));
    }
}
