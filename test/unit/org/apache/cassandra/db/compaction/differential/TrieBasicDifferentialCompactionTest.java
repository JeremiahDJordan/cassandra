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

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Collections;
import java.util.Random;

import org.junit.Test;
import org.junit.runners.Parameterized;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

/** The scenarios of {@link BasicDifferentialCompactionTest}, and more of rows and timestamps, with trie sstables. */
public class TrieBasicDifferentialCompactionTest extends BasicDifferentialCompactionTest
{
    @Parameterized.Parameters(name = "format={0}")
    public static Collection<Object[]> formats()
    {
        return Collections.singletonList(new Object[]{ "trie" });
    }

    @Override
    protected boolean comparesTries()
    {
        return true;
    }

    /** The minimum timestamp of the output must be right for an sstable whose encoding stats are not. */
    @Test
    public void timestampsBelowTheEncodingStats() throws Exception
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        ColumnMetadata v = cfs.metadata().getColumn(ByteBufferUtil.bytes("v"));
        for (int pk = 0; pk < 2; pk++)
            new DirectSSTableWriter(cfs)
                .withoutStats()
                .partition(pk,
                           DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(1000), DeletionTime.LIVE, DirectSSTableWriter.live(v, 1000, 1)),
                           DirectSSTableWriter.row(2, DirectSSTableWriter.liveness(2000), DeletionTime.LIVE, DirectSSTableWriter.live(v, 2000, 1)))
                .write();

        // the iterators write the partitions with the encoding stats of the sstables, and the merger then copies them
        long now = FBUtilities.nowInSeconds();
        try (WithProperties properties = TrieCompactionComparison.Pipeline.TRIE_ITERATOR.select())
        {
            commitCompaction(cfs, cfs.getLiveSSTables(), true, cfs.gcBefore(now), () -> now);
        }
        assertCursorMatchesIterator(cfs);
    }

    /** Rows that only one of the sstables has, in partitions that several have. */
    @Test
    public void interleavedRows() throws Exception
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, b text, m map<int, text>, s set<int>, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        for (int round = 0; round < 3; round++)
        {
            for (int pk = 0; pk < 4; pk++)
            {
                for (int i = 0; i < 10; i++)
                {
                    int ck = i * 30 + round;
                    long timestamp = 1_000_000L * (round + 1) + pk;
                    execute("INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, ck, i, "b" + i, timestamp);
                    // expiring
                    execute("INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?) USING TIMESTAMP ? AND TTL 100000", pk, ck + 3, i, "b" + i, timestamp);
                    // collections, the first with a deletion and the second without
                    execute("INSERT INTO %s (pk, ck, a, m, s) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?", pk, ck + 6, i, map(1, "x", 2, "y"), set(1, 2, 3), timestamp);
                    execute("UPDATE %s USING TIMESTAMP ? SET m = m + ?, s = s + ? WHERE pk = ? AND ck = ?", timestamp, map(3, "z"), set(4), pk, ck + 9);
                    // cells that don't have the times of the row
                    execute("INSERT INTO %s (pk, ck, a, b, m) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?", pk, ck + 12, i, "b" + i, map(1, "x"), timestamp);
                    execute("UPDATE %s USING TIMESTAMP ? SET b = 'c', m = m + ? WHERE pk = ? AND ck = ?", timestamp + 10, map(2, "y"), pk, ck + 12);
                    execute("INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, ck + 15, i, "b" + i, timestamp);
                    execute("DELETE b FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck = ?", timestamp, pk, ck + 15);
                    // only a liveness
                    execute("INSERT INTO %s (pk, ck) VALUES (?, ?) USING TIMESTAMP ?", pk, ck + 18, timestamp);
                    // in more than one sstable
                    execute("INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, i * 30 + 27, round, "b" + i, timestamp);
                }
            }
            // deletions of the rows of other sstables, and of none
            long timestamp = 1_000_000L * (round + 1) + 100;
            execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = 1 AND ck >= ? AND ck < ?", timestamp, 60 + round * 60, 80 + round * 60);
            execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = 2 AND ck = ?", timestamp, 30 + round);
            execute("DELETE a FROM %s USING TIMESTAMP ? WHERE pk = 2 AND ck = ?", timestamp, 30 + (round + 1) % 3 + 3);
            if (round == 1)
                execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = 3", timestamp);
            flush();
        }

        assertCursorMatchesIterator(cfs);
    }

    /** Like {@link #interleavedRows}, with rows that are longer than the buffers they are read with. */
    @Test
    public void interleavedLargeRows() throws Exception
    {
        createTable("CREATE TABLE %s (pk int, ck int, a blob, b blob, m map<int, blob>, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        Random random = new Random(1);
        for (int round = 0; round < 3; round++)
        {
            for (int i = 0; i < 12; i++)
            {
                byte[] value = new byte[random.nextInt(100_000)];
                random.nextBytes(value);
                execute("INSERT INTO %s (pk, ck, a, b, m) VALUES (0, ?, ?, ?, ?)", i * 3 + round, ByteBuffer.wrap(value),
                        ByteBuffer.wrap(value, 0, value.length / 2), map(1, ByteBuffer.wrap(value, 0, value.length / 3), 2, ByteBufferUtil.bytes(i)));
            }
            flush();
        }

        assertCursorMatchesIterator(cfs);
    }
}
