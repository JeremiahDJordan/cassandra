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
package org.apache.cassandra.db.compaction.differential;

import java.util.Collection;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.db.ColumnFamilyStore;

import static org.junit.Assert.assertEquals;

/** Counter tables, which the cursor path compacts as well. */
@RunWith(Parameterized.class)
public class CounterDifferentialCompactionTest extends DifferentialCompactionTester
{
    @Parameterized.Parameter
    public String format;

    @Parameterized.Parameters(name = "format={0}")
    public static Collection<Object[]> formats()
    {
        return List.of(new Object[]{ "big" }, new Object[]{ "bti" });
    }

    @Before
    public void selectFormat()
    {
        selectSSTableFormat(format);
    }

    @After
    public void restoreFormat()
    {
        restoreSelectedFormat();
    }

    private ColumnFamilyStore counters(String columns)
    {
        createTable("CREATE TABLE %s (pk int, ck int, " + columns + ", PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        return cfs;
    }

    @Test
    public void increments() throws Throwable
    {
        ColumnFamilyStore cfs = counters("c counter, d counter, s counter static");
        for (int round = 0; round < 3; round++)
        {
            for (int pk = 0; pk < 10; pk++)
            {
                execute("UPDATE %s SET s = s + ? WHERE pk = ?", (long) round, pk);
                for (int ck = round; ck < 10; ck++)
                    execute("UPDATE %s SET c = c + ?, d = d - ? WHERE pk = ? AND ck = ?", (long) ck, (long) round, pk, ck);
            }
            flush();
        }
        assertCursorMatchesIteratorAcrossGenerations(cfs);
        assertRows(execute("SELECT c, d, s FROM %s WHERE pk = 1 AND ck = 5"), row(15L, -3L, 3L));
    }

    @Test
    public void deletedCounters() throws Throwable
    {
        ColumnFamilyStore cfs = counters("c counter, d counter");
        for (int pk = 0; pk < 6; pk++)
            for (int ck = 0; ck < 6; ck++)
                execute("UPDATE %s SET c = c + 1, d = d + 1 WHERE pk = ? AND ck = ?", pk, ck);
        flush();
        execute("DELETE c FROM %s WHERE pk = 0 AND ck = 0");
        execute("DELETE FROM %s WHERE pk = 1 AND ck = 1");
        execute("DELETE FROM %s WHERE pk = 2 AND ck > 1 AND ck < 4");
        execute("DELETE FROM %s WHERE pk = 3");
        flush();
        assertCursorMatchesIterator(cfs);
        long gcBefore = maxTombstoneLocalDeletionTime(cfs.getLiveSSTables()) + 1;
        CapturedOutput purged = assertCursorMatchesIterator(cfs, cfs.getLiveSSTables(), DEFAULT_TASK, gcBefore);
        assertEquals("rows left after the purge", 36 - 1 - 2 - 6, outputRows(purged));
    }

    /** The data of a dropped counter column is left out, also when it is all that an sstable has of a row. */
    @Test
    public void droppedCounter() throws Throwable
    {
        ColumnFamilyStore cfs = counters("c counter, d counter");
        for (int ck = 0; ck < 6; ck++)
            execute("UPDATE %s SET c = c + 1 WHERE pk = 0 AND ck = ?", ck);
        flush();
        for (int ck = 3; ck < 9; ck++)
            execute("UPDATE %s SET d = d + 1 WHERE pk = 0 AND ck = ?", ck);
        flush();
        alterTable("ALTER TABLE %s DROP d");
        CapturedOutput out = assertCursorMatchesIterator(cfs);
        assertEquals("rows with a kept counter", 6, outputRows(out));
    }
}
