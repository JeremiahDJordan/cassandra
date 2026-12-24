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


import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Smoke scenarios for the differential compaction harness, over the
 * simplest supported table shapes. The edge-case corpus lives in
 * TrieEdgeCaseDifferentialCompactionTest.
 */
@RunWith(Parameterized.class)
public class TrieBasicDifferentialCompactionTest extends TrieDifferentialCompactionTester
{
    @Parameterized.Parameter
    public String format;

    @Parameterized.Parameters(name = "format={0}")
    public static Collection<Object[]> formats()
    {
        return List.of(new Object[]{ "bti" }, new Object[]{ "trie" });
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

    @Test
    public void overlappingOverwrites() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v1 bigint, v2 text, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        for (int round = 0; round < 3; round++)
        {
            for (long pk = 0; pk < 10; pk++)
                for (long ck = 0; ck < 20; ck++)
                    execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)",
                            pk, ck, round * 1000 + ck, "round-" + round + "-" + ck);
            flush();
        }

        assertTrieMatchesBti(cfs);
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
        try (WithProperties properties = Pipeline.TRIE_ITERATOR.select())
        {
            commitCompaction(cfs, cfs.getLiveSSTables(), cfs.gcBefore(now), () -> now);
        }
        assertTrieMatchesBti(cfs);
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

        assertTrieMatchesBti(cfs);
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

        assertTrieMatchesBti(cfs);
    }

    @Test
    public void tombstonesRetained() throws Exception
    {
        // large gc_grace: nothing written below is purgeable at compaction time
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v1 bigint, v2 text, PRIMARY KEY (pk, ck)) " +
                    "WITH gc_grace_seconds = 864000");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        for (long pk = 0; pk < 10; pk++)
            for (long ck = 0; ck < 20; ck++)
                execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", pk, ck, ck, "v" + ck);
        flush();

        // one sstable holding every tombstone kind
        execute("DELETE FROM %s WHERE pk = 1 AND ck = 5");
        execute("DELETE v1 FROM %s WHERE pk = 2 AND ck = 7");
        execute("DELETE FROM %s WHERE pk = 3 AND ck >= 5 AND ck < 15");
        execute("DELETE FROM %s WHERE pk = 4");
        flush();

        // third sstable: writes that land inside the pk 3 range deletion
        for (long ck = 0; ck < 20; ck += 2)
            execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", 3L, ck, ck + 100, "resurrect" + ck);
        flush();

        assertTrieMatchesBti(cfs);
    }

    @Test
    public void tombstonesPurged() throws Exception
    {
        // gc_grace 0: every tombstone written below is purgeable at compaction time
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v1 bigint, PRIMARY KEY (pk, ck)) " +
                    "WITH gc_grace_seconds = 0");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        for (long pk = 0; pk < 6; pk++)
            for (long ck = 0; ck < 10; ck++)
                execute("INSERT INTO %s (pk, ck, v1) VALUES (?, ?, ?)", pk, ck, ck);
        flush();

        execute("DELETE FROM %s WHERE pk = 4");
        execute("DELETE FROM %s WHERE pk = 5 AND ck >= 0 AND ck < 5");
        execute("DELETE FROM %s WHERE pk = 0 AND ck = 0");
        flush();

        // purge boundary: gcBefore goes strictly past the tombstones' local deletion time.
        // The test reads that time from the sstable stats instead of sleeping past wall-clock now.
        long maxLdt = maxTombstoneLocalDeletionTime(cfs.getLiveSSTables());

        CapturedOutput out = assertTrieMatchesBti(cfs, cfs.getLiveSSTables(), DEFAULT_TASK, maxLdt + 1);

        // ABSOLUTE, and this scenario's non-vacuity guard: deriving gcBefore from the sstable stats makes
        // everything above purgeable, so the merge must actually DROP it. Byte-equality cannot see a purge
        // rule both paths get wrong, and maxTombstoneLocalDeletionTime only establishes that a tombstone
        // existed to purge, not that it went. Surviving rows: pk 0 loses ck 0 (9), pk 1..3 keep all 10,
        // pk 4 is dropped whole (0), pk 5 loses ck 0-4 (5).
        assertEquals("expected a single compaction output", 1, out.sstables.size());
        assertTrue("purgeable tombstones and the data they shadow were not dropped; expected totalRows=44, " +
                   "got: " + out.sstables.get(0).statsSummary,
                   out.sstables.get(0).statsSummary.contains("totalRows=44 "));
    }

    /** Same as tombstonesRetained but uncompressed, so Data.db bytes are directly comparable. */
    @Test
    public void tombstonesRetainedUncompressed() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v1 bigint, v2 text, PRIMARY KEY (pk, ck)) " +
                    "WITH gc_grace_seconds = 864000 AND compression = {'enabled': 'false'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        for (long pk = 0; pk < 10; pk++)
            for (long ck = 0; ck < 20; ck++)
                execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", pk, ck, ck, "v" + ck);
        flush();

        execute("DELETE FROM %s WHERE pk = 1 AND ck = 5");
        execute("DELETE v1 FROM %s WHERE pk = 2 AND ck = 7");
        execute("DELETE FROM %s WHERE pk = 3 AND ck >= 5 AND ck < 15");
        execute("DELETE FROM %s WHERE pk = 4");
        flush();

        for (long ck = 0; ck < 20; ck += 2)
            execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", 3L, ck, ck + 100, "resurrect" + ck);
        flush();

        assertTrieMatchesBti(cfs);
    }

    @Test
    public void staticRows() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, s1 bigint static, s2 text static, ck bigint, v1 bigint, " +
                    "PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        for (long pk = 0; pk < 8; pk++)
        {
            execute("INSERT INTO %s (pk, s1, s2, ck, v1) VALUES (?, ?, ?, ?, ?)", pk, pk * 10, "static" + pk, 0L, 0L);
            for (long ck = 1; ck < 5; ck++)
                execute("INSERT INTO %s (pk, ck, v1) VALUES (?, ?, ?)", pk, ck, ck);
        }
        flush();

        // second sstable: static overwrites, plus a partition that holds only a static row
        for (long pk = 0; pk < 4; pk++)
            execute("INSERT INTO %s (pk, s1, s2) VALUES (?, ?, ?)", pk, pk * 100, "updated" + pk);
        execute("INSERT INTO %s (pk, s1) VALUES (?, ?)", 100L, 1L);
        flush();

        assertTrieMatchesBti(cfs);
    }

    /**
     * Compacts a table with no clustering columns. Every partition holds a single row at the empty
     * clustering, so the merge decides on the partition key alone.
     */
    @Test
    public void noClusteringColumns() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint PRIMARY KEY, v1 bigint, v2 text)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        for (long pk = 0; pk < 20; pk++)
            execute("INSERT INTO %s (pk, v1, v2) VALUES (?, ?, ?)", pk, pk, "v" + pk);
        flush();

        // the overlap at pk 10..19 makes the output a genuine merge
        for (long pk = 10; pk < 30; pk++)
            execute("INSERT INTO %s (pk, v1, v2) VALUES (?, ?, ?)", pk, pk + 100, "updated" + pk);
        flush();

        assertEquals("the scenario needs two overlapping sstables to merge", 2, cfs.getLiveSSTables().size());
        assertTrieMatchesBti(cfs);
    }

    /**
     * The harness's slice read-back skips a table with no clustering columns, because its index has no seek
     * to route. This test compacts such a table, reads each partition of the output back
     * with a point read, and checks each merged value.
     */
    @Test
    public void clusteringFreeReadBack() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint PRIMARY KEY, v1 bigint, v2 text)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        // pk -> {v1, v2}; a missing key means the partition must not exist
        Map<Long, Object[]> expected = new HashMap<>();

        // first sstable: pk 0..19
        for (long pk = 0; pk < 20; pk++)
        {
            execute("INSERT INTO %s (pk, v1, v2) VALUES (?, ?, ?)", pk, pk, "v" + pk);
            expected.put(pk, new Object[]{ pk, "v" + pk });
        }
        flush();

        // second, newer sstable: pk 10..29 overwrites the overlap and adds pk 20..29
        for (long pk = 10; pk < 30; pk++)
        {
            execute("INSERT INTO %s (pk, v1, v2) VALUES (?, ?, ?)", pk, pk + 100, "updated" + pk);
            expected.put(pk, new Object[]{ pk + 100, "updated" + pk });
        }
        flush();

        assertEquals("the scenario needs two overlapping sstables to merge", 2, cfs.getLiveSSTables().size());

        long gcBefore = cfs.gcBefore(FBUtilities.nowInSeconds());
        commitCompaction(cfs, cfs.getLiveSSTables(), gcBefore, FBUtilities::nowInSeconds);

        assertEquals("the compaction should have produced a single output sstable",
                     1, cfs.getLiveSSTables().size());
        SSTableReader out = cfs.getLiveSSTables().iterator().next();

        TableMetadata metadata = out.metadata();
        ColumnMetadata v1 = metadata.getColumn(ByteBuffer.wrap("v1".getBytes(StandardCharsets.UTF_8)));
        ColumnMetadata v2 = metadata.getColumn(ByteBuffer.wrap("v2".getBytes(StandardCharsets.UTF_8)));
        assertNotNull("schema is missing column v1", v1);
        assertNotNull("schema is missing column v2", v2);

        ColumnFilter fetchAll = ColumnFilter.all(metadata);

        // point read every key that could exist, including the two just past the end that must not
        for (long pk = 0; pk < 32; pk++)
        {
            DecoratedKey key = cfs.decorateKey(LongType.instance.decompose(pk));
            Row row = readOnlyRow(out, key, fetchAll);
            Object[] want = expected.get(pk);

            if (want == null)
            {
                assertNull("point read of pk " + pk + " returned a row, but the merge should hold no such partition " +
                           "in " + out.descriptor, row);
                continue;
            }

            assertNotNull("point read of pk " + pk + " returned no row from the merged output " + out.descriptor, row);

            Cell<?> cellV1 = row.getCell(v1);
            Cell<?> cellV2 = row.getCell(v2);
            assertNotNull("pk " + pk + ": v1 cell missing in merged output", cellV1);
            assertNotNull("pk " + pk + ": v2 cell missing in merged output", cellV2);

            assertEquals("pk " + pk + ": merged v1 wrong in point read", want[0], LongType.instance.compose(cellV1.buffer()));
            assertEquals("pk " + pk + ": merged v2 wrong in point read", want[1], UTF8Type.instance.compose(cellV2.buffer()));
        }
    }

    /** Reads exactly one partition of {@code sstable} through a full-partition point read; returns its lone row or null. */
    private static Row readOnlyRow(SSTableReader sstable, DecoratedKey key, ColumnFilter fetchAll)
    {
        try (UnfilteredRowIterator partition = sstable.rowIterator(key, Slices.ALL, fetchAll, false,
                                                                   SSTableReadsListener.NOOP_LISTENER))
        {
            Row found = null;
            int rows = 0;
            while (partition.hasNext())
            {
                Unfiltered unfiltered = partition.next();
                if (!unfiltered.isRow())
                    continue;
                rows++;
                found = (Row) unfiltered;
            }
            assertEquals("a clustering-free partition must hold exactly one row on a hit; pk read " + key +
                         " in " + sstable.descriptor, found == null ? 0 : 1, rows);
            return found;
        }
    }
}
