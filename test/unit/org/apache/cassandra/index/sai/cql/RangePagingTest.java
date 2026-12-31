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

import org.junit.Test;
import org.junit.runners.Parameterized;

import org.apache.cassandra.Util;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.inject.Injections;

import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThat;

public class RangePagingTest extends SAITester.Versioned
{
    private static final int PAGE_SIZE = 50;
    private static final int ROWS = 1000;
    // Not a multiple of PAGE_SIZE so a page boundary crosses between colliding partitions.
    private static final int COLLISION_ROWS_PER_PARTITION = 525;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data()
    {
        // Partition-aware, and the V2, V9, and V10 row-aware primary key maps.
        return List.of(new Object[]{ Version.AA }, new Object[]{ Version.EC }, new Object[]{ Version.GA }, new Object[]{ Version.JA });
    }

    private final Injections.Counter keys = Injections.newCounter("PagingKeys")
                                                     .add(newInvokePoint().onClass(QueryController.class).onMethod("selects"))
                                                     .build();

    @Test
    public void testWidePartition() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, ck int, s int static, v int, PRIMARY KEY ((a, b), ck))");
        createSAIIndex("a", null);
        createSAIIndex("s", null);
        createSAIIndex("v", null);
        execute("INSERT INTO %s (a, b, s) VALUES (1, 2, 3)");
        Object[][] expected = new Object[ROWS][];
        // Split even and odd rows across a flush so paging seeks hit both exact and absent keys
        // across SSTable + memtable and across multiple SSTables.
        for (int ck = 0; ck < ROWS; ck += 2)
        {
            execute("INSERT INTO %s (a, b, ck, v) VALUES (1, 2, ?, 4)", ck);
            expected[ck] = row(ck, 3);
        }
        flush();
        for (int ck = 1; ck < ROWS; ck += 2)
        {
            execute("INSERT INTO %s (a, b, ck, v) VALUES (1, 2, ?, 4)", ck);
            expected[ck] = row(ck, 3);
        }

        Injections.inject(keys);
        beforeAndAfterFlush(() -> {
            String select = "SELECT ck, s FROM %s WHERE ";
            assertPaged(select + "v = 4", expected);
            // Intersect both indexes even when one predicate would suffice.
            String intersect = " WITH optimizer_options = {'query_optimization_level': '0'}";
            assertPaged(select + "a = 1 AND v = 4" + intersect, expected);
            assertPaged(select + "s = 3 AND v = 4" + intersect, expected);
            assertRowsNet(executeNetWithPaging(select + "s = 3", PAGE_SIZE), expected);
        });
    }

    @Test
    public void testDescendingClusteringWithTokenCollisions() throws Throwable
    {
        createTable("CREATE TABLE %s (pk blob, ck int, v int, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        createSAIIndex("v", null);
        List<DecoratedKey> partitions = Util.generateMurmurCollisions(getCurrentColumnFamilyStore().getPartitioner(), "k", 2);
        Object[][] expected = new Object[COLLISION_ROWS_PER_PARTITION * partitions.size()][];
        for (int p = 0; p < partitions.size(); p++)
        {
            DecoratedKey key = partitions.get(p);
            for (int ck = COLLISION_ROWS_PER_PARTITION - 1; ck >= 0; ck--)
                expected[p * COLLISION_ROWS_PER_PARTITION + (COLLISION_ROWS_PER_PARTITION - 1 - ck)] = row(key.getKey(), ck);
        }
        for (DecoratedKey key : partitions)
            for (int ck = COLLISION_ROWS_PER_PARTITION - 1; ck >= 0; ck -= 2)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, 1)", key.getKey(), ck);
        flush();
        for (DecoratedKey key : partitions)
            for (int ck = COLLISION_ROWS_PER_PARTITION - 2; ck >= 0; ck -= 2)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, 1)", key.getKey(), ck);

        Injections.inject(keys);
        beforeAndAfterFlush(() -> assertPaged("SELECT pk, ck FROM %s WHERE v = 1", expected));
    }

    private void assertPaged(String query, Object[][] expected)
    {
        keys.reset();
        assertRowsNet(executeNetWithPaging(query, PAGE_SIZE), expected);
        // Count candidates before the paging filter, including the boundary row on each resumed page.
        if (version != Version.AA)
            assertThat(keys.get()).as(query).isBetween((long) expected.length, 2L * expected.length);
    }
}
