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

package org.apache.cassandra.db.memtable;

import java.math.BigDecimal;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;

/**
 * Decimal clustering keys, set elements and map keys with a scale of Integer.MAX_VALUE, read from the default trie
 * memtable and after a flush.
 */
public class DecimalScaleLimitMemtableTest extends CQLTester
{
    private static final BigDecimal[] VALUES = { new BigDecimal("-5E-2147483647"), new BigDecimal("1E-2147483647"), new BigDecimal("1.25") };

    @Test
    public void testClusteringAndCellPaths() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck decimal, v int, s set<decimal>, m map<decimal, int>, PRIMARY KEY (pk, ck))");
        disableCompaction();
        for (int i = 0; i < VALUES.length; i++)
            execute("INSERT INTO %s (pk, ck, v, s, m) VALUES (0, ?, ?, ?, ?)", VALUES[i], i, set(VALUES[i]), map(VALUES[i], i));

        assertClusteringAndCellPaths();
        flush();
        assertClusteringAndCellPaths();
    }

    private void assertClusteringAndCellPaths() throws Throwable
    {
        assertRows(execute("SELECT * FROM %s WHERE pk = 0"),
                   row(0, VALUES[0], map(VALUES[0], 0), set(VALUES[0]), 0),
                   row(0, VALUES[1], map(VALUES[1], 1), set(VALUES[1]), 1),
                   row(0, VALUES[2], map(VALUES[2], 2), set(VALUES[2]), 2));
        for (int i = 0; i < VALUES.length; i++)
            assertRows(execute("SELECT v FROM %s WHERE pk = 0 AND ck = ?", VALUES[i]), row(i));
    }
}
