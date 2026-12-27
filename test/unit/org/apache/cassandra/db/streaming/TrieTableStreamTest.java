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

package org.apache.cassandra.db.streaming;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import com.google.common.collect.Iterables;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.KeyReader;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/// Streams of parts of trie sstables, whose partitions are sent as they are.
public class TrieTableStreamTest extends CQLTester
{
    private static final String SAVED_STORAGE_COMPAT_MODE = CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.getString();
    private static final int PARTITIONS = 40;

    static
    {
        CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(StorageCompatibilityMode.NONE.name());
    }

    private SSTableFormat<?, ?> previousFormat;
    private DataStorageSpec.LongBytesBound previousFailThreshold;

    @AfterClass
    public static void restoreStorageCompatMode()
    {
        if (SAVED_STORAGE_COMPAT_MODE != null)
            CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(SAVED_STORAGE_COMPAT_MODE);
    }

    @Before
    public void selectTrieFormat()
    {
        previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        previousFailThreshold = DatabaseDescriptor.getCoordinatorReadSizeFailThreshold();
        DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(null);
    }

    @After
    public void restoreFormat()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
        DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(previousFailThreshold);
    }

    @Test
    public void testPartialRanges() throws Throwable
    {
        for (String compression : new String[]{ "{'enabled': false}", "{'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}" })
        {
            writeTable(compression);
            assertStreams(TrieTableFormat.getInstance());
        }
    }

    @Test
    public void testReceiverWithIndex() throws Throwable
    {
        writeTable("{'class': 'LZ4Compressor'}");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex'");
        assertStreams(TrieTableFormat.getInstance());
        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            Object[][] rows = getRows(execute("SELECT pk, ck, v FROM %s WHERE pk = ? AND ck = 3", pk));
            if (rows.length > 0 && rows[0][2] != null)
                assertRows(execute("SELECT pk, ck, v FROM %s WHERE v = ?", rows[0][2]), rows[0]);
        }
    }

    @Test
    public void testReceiverOfOtherFormat() throws Throwable
    {
        writeTable("{'class': 'LZ4Compressor'}");
        assertStreams(BtiFormat.getInstance());
    }

    @Test
    public void testReceiverWithOtherColumns() throws Throwable
    {
        writeTable("{'class': 'LZ4Compressor'}");
        // Changes the numbers of the columns, and leaves data of a dropped one in the sstable.
        execute("ALTER TABLE %s ADD a int");
        execute("ALTER TABLE %s DROP dropped");
        assertStreams(TrieTableFormat.getInstance());
    }

    /// The cells of counters are changed when they are streamed.
    @Test
    public void testCounters() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, c counter, s counter static, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        for (int round = 0; round < 2; round++)
        {
            for (int pk = 0; pk < PARTITIONS + 2; pk++)
            {
                execute("UPDATE %s SET s = s + 1 WHERE pk = ?", pk);
                for (int ck = 0; ck < 3; ck++)
                    execute("UPDATE %s SET c = c + ? WHERE pk = ? AND ck = ?", 10L * pk + round, pk, ck);
            }
            flush();
        }
        compact();
        assertStreams(TrieTableFormat.getInstance());
    }

    /// Nothing is written of a partition that only has data of a column that the receiver does not have any more.
    @Test
    public void testPartitionsOfDroppedColumn() throws Throwable
    {
        for (boolean hasOthers : new boolean[]{ true, false })
        {
            createTable("CREATE TABLE %s (pk int, ck int, v int, dropped int, sdropped int static, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
            disableCompaction();
            for (int pk = 0; pk < 20; pk++)
            {
                execute("UPDATE %s SET dropped = 1 WHERE pk = ? AND ck = 0", pk);
                execute("UPDATE %s SET sdropped = 1 WHERE pk = ?", pk);
            }
            if (hasOthers)
                execute("INSERT INTO %s (pk, ck, v) VALUES (7, 1, 1)");
            flush();
            execute("ALTER TABLE %s DROP dropped");
            execute("ALTER TABLE %s DROP sdropped");

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            SSTableReader source = Iterables.getOnlyElement(cfs.getLiveSSTables());
            Ref<SSTableReader> ref = source.ref();
            boolean streamEntireSSTables = DatabaseDescriptor.streamEntireSSTables();
            DatabaseDescriptor.setStreamEntireSSTables(false);
            try
            {
                cfs.getTracker().removeUnsafe(cfs.getLiveSSTables());
                DseStreamTestUtil.streamToThisNode(cfs, source, false);
            }
            finally
            {
                DatabaseDescriptor.setStreamEntireSSTables(streamEntireSSTables);
                ref.release();
            }
            List<DecoratedKey> received = new ArrayList<>();
            for (SSTableReader sstable : cfs.getLiveSSTables())
            {
                try (KeyReader keys = sstable.keyReader())
                {
                    for (; !keys.isExhausted(); keys.advance())
                        received.add(cfs.decorateKey(keys.key()));
                }
            }
            assertEquals(hasOthers ? List.of(cfs.decorateKey(Int32Type.instance.decompose(7))) : List.of(), received);
            if (hasOthers)
                assertRows(execute("SELECT * FROM %s"), row(7, 1, 1));
        }
    }

    /// Makes an sstable with partitions of all kinds.
    private void writeTable(String compression) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, dropped text, v int, m map<int, text>, l list<int>, s int static, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compression = " + compression);
        disableCompaction();
        Map<Integer, String> large = new HashMap<>();
        for (int i = 0; i < 500; i++)
            large.put(i, "element " + i);
        for (int round = 0; round < 2; round++)
        {
            int time = 100 + round;
            for (int pk = 0; pk < PARTITIONS; pk++)
            {
                execute("INSERT INTO %s (pk, ck, v, dropped) VALUES (?, ?, ?, 'dropped') USING TIMESTAMP " + time, pk, round, 1000 * pk + round);
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, 3, ?) USING TIMESTAMP " + time, pk, 1000 * pk + 3);
                switch (pk % 10)
                {
                    case 1:
                        execute("INSERT INTO %s (pk, s) VALUES (?, 5) USING TIMESTAMP " + time, pk);
                        break;
                    case 2:
                        execute("DELETE FROM %s USING TIMESTAMP " + time + " WHERE pk = ? AND ck > ? AND ck < 20", pk, 10 + round);
                        break;
                    case 3:
                        execute("DELETE v FROM %s USING TIMESTAMP " + time + " WHERE pk = ? AND ck = 1", pk);
                        break;
                    case 4:
                        execute("INSERT INTO %s (pk, ck, m, l) VALUES (?, 4, ?, [1, 2]) USING TIMESTAMP " + time, pk, map(round, "a"));
                        break;
                    case 5:
                        execute("INSERT INTO %s (pk, ck, m) VALUES (?, 4, ?) USING TIMESTAMP " + time, pk, large);
                        break;
                    case 6:
                        execute("INSERT INTO %s (pk, ck, v) VALUES (?, 4, 6) USING TIMESTAMP " + time + " AND TTL 100000", pk);
                        break;
                    case 7:
                        execute("DELETE m[?] FROM %s USING TIMESTAMP " + time + " WHERE pk = ? AND ck = 9", round, pk);
                        break;
                    case 8:
                        execute("DELETE FROM %s USING TIMESTAMP 50 WHERE pk = ?", pk);
                        break;
                    default:
                        break;
                }
            }
            flush();
        }
        // Deletions of cells are moved by a compaction.
        compact();

        // A partition that is too large to be sent at once.
        Random random = new Random(1);
        byte[] value = new byte[1 << 19];
        for (int ck = 0; ck * value.length <= TrieTableStreamWriter.MAX_FRAME_LENGTH; ck++)
        {
            random.nextBytes(value);
            execute("INSERT INTO %s (pk, ck, v, m) VALUES (?, ?, ?, ?)", PARTITIONS, ck, -ck, map(1, "a".repeat(value.length)));
        }
        execute("INSERT INTO %s (pk, ck, v) VALUES (?, 3, 7)", PARTITIONS + 1);
        flush();
        compact();
    }

    /// Streams parts of the sstable of the table to this node, and checks that it gets the partitions in them.
    private void assertStreams(SSTableFormat<?, ?> receiverFormat) throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieTableReader source = (TrieTableReader) Iterables.getOnlyElement(cfs.getLiveSSTables());
        List<DecoratedKey> keys = new ArrayList<>();
        for (int pk = 0; pk < PARTITIONS + 2; pk++)
            keys.add(cfs.decorateKey(Int32Type.instance.decompose(pk)));
        keys.sort(null);
        Map<Integer, Object[][]> rows = new HashMap<>();
        for (int pk = 0; pk < PARTITIONS + 2; pk++)
            rows.put(pk, getRows(execute("SELECT * FROM %s WHERE pk = ?", pk)));

        DatabaseDescriptor.setSelectedSSTableFormat(receiverFormat);
        Ref<SSTableReader> ref = source.ref();
        try
        {
            Token min = cfs.getPartitioner().getMinimumToken();
            int last = keys.size() - 1;
            // All but the first partition, some in two ranges, and none.
            int[][] parts = { { 1, last + 1 }, { 3, 10, 15, last - 1 }, { 5, 5 } };
            for (int[] part : parts)
            {
                List<Range<Token>> ranges = new ArrayList<>();
                for (int i = 0; i < part.length; i += 2)
                {
                    if (part[i] < part[i + 1])
                        ranges.add(new Range<>(keys.get(part[i] - 1).getToken(), part[i + 1] > last ? min : keys.get(part[i + 1] - 1).getToken()));
                }
                if (ranges.isEmpty())
                    ranges.add(new Range<>(keys.get(last).getToken(), min));
                cfs.getTracker().removeUnsafe(cfs.getLiveSSTables());
                DseStreamTestUtil.streamToThisNode(cfs, source, ranges, false, StreamOperation.REPAIR);
                for (int i = 0; i <= last; i++)
                {
                    int pk = Int32Type.instance.compose(keys.get(i).getKey());
                    Token token = keys.get(i).getToken();
                    boolean isStreamed = ranges.stream().anyMatch(range -> range.contains(token));
                    Object[][] found = getRows(execute("SELECT * FROM %s WHERE pk = ?", pk));
                    assertTrue(pk + " in " + Arrays.toString(part), Arrays.deepEquals(isStreamed ? rows.get(pk) : new Object[0][], found));
                }
                for (SSTableReader received : cfs.getLiveSSTables())
                {
                    assertEquals(receiverFormat, received.descriptor.getFormat());
                    try (IVerifier verifier = received.getVerifier(cfs, new OutputHandler.LogOutput(), true,
                                                                   IVerifier.options().extendedVerification(true).validateAllRows(true).build()))
                    {
                        verifier.verify();
                    }
                }
            }
            // For the caller, with all but the first partition.
            cfs.getTracker().removeUnsafe(cfs.getLiveSSTables());
            DseStreamTestUtil.streamToThisNode(cfs, source, List.of(new Range<>(keys.get(0).getToken(), min)), false, StreamOperation.REPAIR);
        }
        finally
        {
            ref.release();
        }
    }
}
