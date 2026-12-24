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

package org.apache.cassandra.db.compaction.differential;

import java.util.Collection;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CursorReadRecords;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Tests how SortedStringTableCursor reads multi-cell (complex) columns.
 *
 * Each test reads one sstable with the cursor and with the standard iterator, and compares the two
 * results cell by cell through {@link CursorReadRecords}.
 */
@RunWith(Parameterized.class)
public class ComplexColumnCursorReadTest extends CQLTester
{
    @Parameterized.Parameter
    public String format;

    @Parameterized.Parameters(name = "format={0}")
    public static Collection<Object[]> formats()
    {
        return List.of(new Object[]{ "big" }, new Object[]{ "bti" });
    }

    private SSTableFormat<?, ?> originalFormat;

    @Before
    public void selectFormat()
    {
        originalFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get(format));
    }

    @After
    public void restoreFormat()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(originalFormat);
    }

    private void assertCursorReadsMatch() throws Exception
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        flush();
        assertEquals("expected exactly one sstable", 1, cfs.getLiveSSTables().size());
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();

        List<String> records = CursorReadRecords.cursorRecordsMatchingIterator(sstable);

        // The scenario must give complex columns and cells that hold a path.
        assertTrue("scenario produced no complex column records",
                   records.stream().anyMatch(r -> r.startsWith("CPLX")));
        assertTrue("scenario produced no path-carrying cells",
                   records.stream().anyMatch(r -> r.startsWith("CELL") && !r.contains("path=-")));
    }

    @Test
    public void multiCellCollections() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, m map<text, bigint>, s set<int>, l list<text>, v text, " +
                    "PRIMARY KEY (pk, ck))");
        getCurrentColumnFamilyStore().disableAutoCompaction();

        for (long pk = 0; pk < 4; pk++)
            for (long ck = 0; ck < 6; ck++)
            {
                execute("INSERT INTO %s (pk, ck, m, s, l, v) VALUES (?, ?, ?, ?, ?, ?)",
                        pk, ck, map("k" + ck, ck, "x", pk), set((int) ck, 42), list("a" + ck, "b"), "v" + ck);
                // An update of one element adds a cell and makes no complex deletion.
                execute("UPDATE %s SET m[?] = ? WHERE pk = ? AND ck = ?", "extra" + ck, ck * 10, pk, ck);
            }
        // An overwrite of the whole collection makes a complex deletion and new cells. The
        // memtable merges them.
        execute("UPDATE %s SET m = ? WHERE pk = ? AND ck = ?", map("only", 1L), 1L, 1L);

        assertCursorReadsMatch();
    }

    /**
     * If one complex column in a row has a deletion, the row writes a deletion for every complex
     * column, and a column without one gets LIVE.  The reader must read that back as LIVE, as the
     * iterator does.
     */
    @Test
    public void liveComplexDeletionBesideDeletedCollection() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, a set<int>, b set<int>, PRIMARY KEY (pk, ck))");
        getCurrentColumnFamilyStore().disableAutoCompaction();

        // a is overwritten, which makes a complex deletion; b only gets an element, which makes none
        execute("UPDATE %s SET a = ?, b = b + ? WHERE pk = ? AND ck = ?", set(1), set(2), 1L, 1L);

        assertCursorReadsMatch();
    }

    /** A complex column that holds a deletion and no cells, alone in its row and beside other columns. */
    @Test
    public void deletionOnlyComplexColumns() throws Exception
    {
        // The column zz sorts after the columns a and b. If zz holds a deletion and no cells, it
        // is the last column of the row, which tests the path that returns -1.
        createTable("CREATE TABLE %s (pk bigint, ck bigint, a text, b bigint, zz map<text, bigint>, " +
                    "PRIMARY KEY (pk, ck))");
        getCurrentColumnFamilyStore().disableAutoCompaction();

        for (long ck = 0; ck < 8; ck++)
            execute("INSERT INTO %s (pk, ck, a, b, zz) VALUES (?, ?, ?, ?, ?)", 1L, ck, "a" + ck, ck, map("m" + ck, ck));
        // Delete the collection on some rows, but keep the rows.
        for (long ck = 0; ck < 8; ck += 2)
            execute("DELETE zz FROM %s WHERE pk = ? AND ck = ?", 1L, ck);
        // Make a row that holds the key and the deleted complex column, and nothing else.
        execute("DELETE zz FROM %s WHERE pk = ? AND ck = ?", 1L, 100L);

        assertCursorReadsMatch();
    }

    @Test
    public void multiCellUdtAndStatics() throws Exception
    {
        String udt = createType("CREATE TYPE %s (a int, b text)");
        createTable("CREATE TABLE %s (pk bigint, sm map<text, bigint> static, ck bigint, u " + udt + ", v text, " +
                    "PRIMARY KEY (pk, ck))");
        getCurrentColumnFamilyStore().disableAutoCompaction();

        for (long pk = 0; pk < 3; pk++)
        {
            execute("UPDATE %s SET sm[?] = ? WHERE pk = ?", "static" + pk, pk, pk);
            for (long ck = 0; ck < 5; ck++)
            {
                execute("INSERT INTO %s (pk, ck, u, v) VALUES (?, ?, {a: ?, b: ?}, ?)", pk, ck, (int) ck, "f" + ck, "v" + ck);
                execute("UPDATE %s SET u.b = ? WHERE pk = ? AND ck = ?", "updated" + ck, pk, ck); // field-level cell
            }
        }

        assertCursorReadsMatch();
    }

    @Test
    public void sparseRowsWithComplex() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, a text, m map<text, bigint>, z text, " +
                    "PRIMARY KEY (pk, ck))");
        getCurrentColumnFamilyStore().disableAutoCompaction();

        for (long ck = 0; ck < 12; ck++)
        {
            switch ((int) (ck % 4))
            {
                case 0: execute("INSERT INTO %s (pk, ck, a, m, z) VALUES (?, ?, ?, ?, ?)", 1L, ck, "a", map("k", ck), "z"); break;
                case 1: execute("UPDATE %s SET m[?] = ? WHERE pk = ? AND ck = ?", "only", ck, 1L, ck); break; // complex only
                case 2: execute("INSERT INTO %s (pk, ck, a) VALUES (?, ?, ?)", 1L, ck, "a" + ck); break;      // simple only
                case 3: execute("UPDATE %s SET z = ?, m[?] = ? WHERE pk = ? AND ck = ?", "z" + ck, "k2", ck, 1L, ck); break;
            }
        }

        assertCursorReadsMatch();
    }
}
