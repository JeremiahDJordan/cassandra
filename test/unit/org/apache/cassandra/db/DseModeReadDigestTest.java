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

package org.apache.cassandra.db;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_9;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Read digests in the DSE modes: of a frozen UDT value with fewer fields than its type, which a cell read from an
 * sstable digests with the type its header records, a cell from a memtable and data sent by another replica with the
 * schema's, and a coordinator also compares as stored; of the cells of a not queried collection older than their
 * row's liveness info, kept wherever the cells are stored; and of partitions without rows, against the digests DSE
 * 6.8.66 and 6.9.26 nodes sent for the same partitions, and without the modes.
 */
public class DseModeReadDigestTest extends CQLTester
{
    private static final ByteBuffer TWO_FIELDS = TupleType.buildValue(ByteBufferUtil.bytes(1), ByteBufferUtil.bytes(2));

    // with a frozen UDT column, whose tables' local data is digested as it is read
    private static final String TABLE = "CREATE TABLE %s (k int PRIMARY KEY, a int, c int, s set<int>, m map<int, int>, u frozen<%s>) WITH memtable = '%s'";
    private static final String[] MEMTABLES = { "default", "skiplist", "trie_stage1", "trie_stage2", "trie_stage3", "persistent_memory" };

    // the digest of nothing, which DSE sends for a partition without a deletion, static row or rows
    private static final String EMPTY = "d41d8cd98f00b204e9800998ecf8427e";

    private StorageCompatibilityMode mode;
    private String type;

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    @Test
    public void testUdtWrittenBeforeAlterType() throws Throwable
    {
        ByteBuffer padded = paddedDigest();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v frozen<" + type + ">)");
        execute("INSERT INTO %s (k, v) VALUES (0, ?) USING TIMESTAMP 1", TWO_FIELDS);
        flush();
        ByteBuffer unpadded = digest(false);
        execute("ALTER TYPE " + KEYSPACE + "." + type + " ADD c int");
        reopenSSTables();

        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_8);
        assertThat(digest(false)).isEqualTo(unpadded);
        assertThat(digest(true)).isEqualTo(unpadded);
        ReadResponse remote = remoteResponse(command(true));
        assertThat(remote.digest(command(true))).isEqualTo(padded);
        assertThat(remote.digestWithoutUdtPadding(command(true))).isEqualTo(unpadded);

        // rewritten with the type that has c
        compact();
        reopenSSTables();
        assertThat(digest(false)).isEqualTo(padded);
        assertThat(digest(true)).isEqualTo(padded);
        assertThat(response(command(true)).digestWithoutUdtPadding(command(true))).isEqualTo(unpadded);

        // DSE 5.1 digests UDT values as stored
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        assertThat(digest(false)).isEqualTo(unpadded);
        assertThat(remoteResponse(command(true)).digest(command(true))).isEqualTo(unpadded);

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        assertThat(digest(false)).isEqualTo(unpadded);
    }

    @Test
    public void testUdtWrittenAfterAlterType() throws Throwable
    {
        ByteBuffer padded = paddedDigest();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v frozen<" + type + ">)");
        execute("ALTER TYPE " + KEYSPACE + "." + type + " ADD c int");
        execute("INSERT INTO %s (k, v) VALUES (0, ?) USING TIMESTAMP 1", TWO_FIELDS);

        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_9);
        assertThat(digest(false)).isEqualTo(padded);
        assertThat(digest(true)).isEqualTo(padded);
        flush();
        assertThat(digest(false)).isEqualTo(padded);
        assertThat(digest(true)).isEqualTo(padded);
    }

    @Test
    public void testUdtDigestOfOwnData() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int, b int)");
        createTable("CREATE TABLE %s (k int, c int, s frozen<" + type + "> static, v frozen<" + type + ">, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, s) VALUES (0, ?)", TWO_FIELDS);
        for (int c = 0; c < 4; c++)
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, ?)", c, TWO_FIELDS);
        flush();
        execute("DELETE FROM %s WHERE k = 0 AND c >= 1 AND c < 3");
        execute("ALTER TYPE " + KEYSPACE + "." + type + " ADD c int");

        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_8);
        for (AbstractReadCommandBuilder builder : new AbstractReadCommandBuilder[]{ Util.cmd(getCurrentColumnFamilyStore(), 0),
                                                                                    Util.cmd(getCurrentColumnFamilyStore(), 0).reverse(),
                                                                                    Util.cmd(getCurrentColumnFamilyStore(), 1) })
        {
            ReadCommand command = builder.build();
            assertThat(response(command).digest(command)).isEqualTo(response(command.copyAsDigestQuery()).digest(command));
        }
    }

    /**
     * The digest of the value with c as null, written as such with the type that has c.
     */
    private ByteBuffer paddedDigest() throws Throwable
    {
        type = createType("CREATE TYPE %s (a int, b int)");
        String other = createType("CREATE TYPE %s (a int, b int, c int)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v frozen<" + other + ">)");
        execute("INSERT INTO %s (k, v) VALUES (0, {a: 1, b: 2, c: null}) USING TIMESTAMP 1");
        return digest(false);
    }

    private ByteBuffer digest(boolean dataResponse)
    {
        ReadCommand command = command(dataResponse);
        return response(command).digest(command);
    }

    private ReadCommand command(boolean dataResponse)
    {
        ReadCommand command = Util.cmd(getCurrentColumnFamilyStore(), 0).build();
        return dataResponse ? command : command.copyAsDigestQuery();
    }

    // in NONE: this JVM writes the sstable format of the mode it started in, which a DSE mode doesn't import
    private void reopenSSTables()
    {
        LifecycleTransaction.waitForDeletions();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.clearUnsafe();
        StorageCompatibilityMode current = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        try
        {
            cfs.loadNewSSTables();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(current);
        }
    }

    /**
     * The response to {@code command} as StorageProxy makes it for a local read.
     */
    private static ReadResponse response(ReadCommand command)
    {
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            return command.createLocalResponse(iterator, controller.getRepairedDataInfo());
        }
    }

    /**
     * The data response to {@code command} as a coordinator receives it from another replica.
     */
    private static ReadResponse remoteResponse(ReadCommand command) throws Throwable
    {
        ReadResponse response;
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            response = command.createResponse(iterator, controller.getRepairedDataInfo());
        }
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadResponse.serializer.serialize(response, out, MessagingService.current_version);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                return ReadResponse.serializer.deserialize(in, MessagingService.current_version);
            }
        }
    }

    /**
     * For every memtable, with the older cells and the marker in a memtable or in an sstable, the digests of the query
     * in DSE_6_8 are the same everywhere, and those of the row written without the older not queried simple cell, and
     * the same in DSE_5_1.
     */
    @Test
    public void testNotQueriedCellsOlderThanRowMarker() throws Throwable
    {
        String type = createType("CREATE TYPE %s (x int, y int)");
        // The digests include the local deletion and expiration times, so every write is done at the same time.
        long nowInSec = FBUtilities.nowInSeconds();
        List<String[]> tables = new ArrayList<>();
        for (String memtable : MEMTABLES)
        {
            for (boolean flush : new boolean[]{ false, true })
            {
                String table = createTable(String.format(TABLE, "%s", type, memtable));
                String without = createTable(String.format(TABLE, "%s", type, memtable));
                for (String t : new String[]{ table, without })
                {
                    disableCompaction(KEYSPACE, t);
                    writeAt(nowInSec, t, t.equals(table) ? "UPDATE %s USING TIMESTAMP 1 SET a = 1, s = {1}, m = {1: 1} WHERE k = 0"
                                                         : "UPDATE %s USING TIMESTAMP 1 SET s = {1}, m = {1: 1} WHERE k = 0");
                    writeAt(nowInSec, t, "INSERT INTO %s (k, c) VALUES (0, 3) USING TIMESTAMP 2");
                    if (flush)
                        flush(KEYSPACE, t);
                }
                tables.add(new String[]{ memtable + (flush ? ", sstable" : ", memtable"), table, without });
            }
        }
        Map<String, String> digests = new LinkedHashMap<>();
        for (String[] table : tables)
        {
            String read = String.format("SELECT c FROM %s WHERE k = 0", KEYSPACE + '.' + table[1]);
            DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_8);
            String digest = digests(read, nowInSec);
            assertThat(digest).as(table[0]).isEqualTo(digests(String.format("SELECT c FROM %s WHERE k = 0", KEYSPACE + '.' + table[2]), nowInSec));
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            assertThat(digests(read, nowInSec)).as(table[0]).isEqualTo(digest);
            digests.put(table[0], digest);
        }
        assertThat(new HashSet<>(digests.values())).as(digests.toString()).hasSize(1);
    }

    /**
     * The digest of the read as a digest read, which its data read locally and its data sent by another replica have.
     */
    private static String digests(String query, long nowInSec) throws Throwable
    {
        ReadCommand command = readCommand(query, nowInSec);
        String digest = ByteBufferUtil.bytesToHex(response(command.copyAsDigestQuery()).digest(command));
        assertThat(ByteBufferUtil.bytesToHex(response(command).digest(command))).as("local data").isEqualTo(digest);
        assertThat(ByteBufferUtil.bytesToHex(remoteResponse(command).digest(command))).as("remote data").isEqualTo(digest);
        return digest;
    }

    private static ReadCommand readCommand(String query, long nowInSec)
    {
        SelectStatement statement = (SelectStatement) QueryProcessor.parseStatement(query).prepare(ClientState.forInternalCalls());
        return (ReadCommand) ((SinglePartitionReadQuery.Group<?>) statement.getQuery(QueryOptions.DEFAULT, nowInSec)).queries.get(0);
    }

    private static void writeAt(long nowInSec, String table, String write)
    {
        QueryProcessor.executeInternalWithNowInSec(String.format(write, KEYSPACE + '.' + table), nowInSec);
    }

    @Test
    public void testEmptyPartitionsInDseData() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c))");
        // data DSE sent for a partition never written, one with a purged partition deletion, and one with a static row
        // only, read without the static column; each response starts with its empty digest and the data's length
        Object[][] responses = { { DSE_6_8, "SELECT * FROM %s WHERE k = 1634", "000e0001040000066200000000010100" },
                                 { DSE_6_8, "SELECT * FROM %s WHERE k = 2432", "001a0001040000098000fffffadfb5522587d0f01513bbe701000100" },
                                 { DSE_6_8, "SELECT v FROM %s WHERE k = 2348", "001a0001040000092c00fffffadfb5522583e8f01513bbe700000100" },
                                 { DSE_6_9, "SELECT * FROM %s WHERE k = 2112", "000e0001040000084000000000010100" },
                                 { DSE_6_9, "SELECT * FROM %s WHERE k = 3233", "001a00010400000ca100fffffadfb5522587d0f01513bbd801000100" },
                                 { DSE_6_9, "SELECT v FROM %s WHERE k = 3098", "001a00010400000c1a00fffffadfb5522583e8f01513bbd800000100" } };
        for (Object[] response : responses)
        {
            DatabaseDescriptor.setStorageCompatibilityMode((StorageCompatibilityMode) response[0]);
            ReadCommand command = parseReadCommand((String) response[1]);
            assertThat(hexDigest(dseDataResponse((String) response[2]), command)).isEqualTo(EMPTY);
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        assertThat(hexDigest(dseDataResponse("000e0001040000066200000000010100"), parseReadCommand("SELECT * FROM %s WHERE k = 1634")))
        .isEqualTo("4682f5cb23697c447ba81c88d4954a63");
    }

    @Test
    public void testPartitionDeletion() throws Throwable
    {
        // deletions of a fixed time stay unpurged
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 2000000000");
        execute("INSERT INTO %s (k, c, s, v) VALUES (0, 0, 0, 0)");
        // the digests DSE replicas sent for these partitions, from memtables and sstables
        Object[][] deletions = { { DSE_6_8, 1483, 1796494815L, "857e27eb47f01857fe07841166c4eec8" },
                                 { DSE_6_9, 1961, 1796494801L, "c9c1f56c4e9bdfc7ed4dc9419c1389ee" } };
        for (Object[] deletion : deletions)
            new Mutation(PartitionUpdate.fullPartitionDelete(currentTableMetadata(), ByteBufferUtil.bytes((int) deletion[1]), 2000, (long) deletion[2])).apply();

        for (boolean flushed : new boolean[]{ false, true })
        {
            if (flushed)
                flush();
            for (Object[] deletion : deletions)
            {
                DatabaseDescriptor.setStorageCompatibilityMode((StorageCompatibilityMode) deletion[0]);
                for (ReadCommand command : new ReadCommand[]{ Util.cmd(getCurrentColumnFamilyStore(), deletion[1]).build(),
                                                              parseReadCommand("SELECT * FROM %s WHERE k = " + deletion[1]) })
                {
                    assertThat(hexDigest(response(command.copyAsDigestQuery()), command)).isEqualTo(deletion[3]);
                    assertThat(hexDigest(response(command), command)).isEqualTo(deletion[3]);
                }
            }
        }
    }

    private static String hexDigest(ReadResponse response, ReadCommand command)
    {
        return Hex.bytesToHex(ByteBufferUtil.getArray(response.digest(command)));
    }

    private static ReadResponse dseDataResponse(String response) throws Throwable
    {
        try (DataInputBuffer in = new DataInputBuffer(Hex.hexToBytes(response)))
        {
            return ReadResponse.serializer.deserialize(in, VERSION_3014);
        }
    }
}
