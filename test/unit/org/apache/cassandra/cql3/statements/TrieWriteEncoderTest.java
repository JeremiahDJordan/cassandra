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

package org.apache.cassandra.cql3.statements;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.google.common.collect.HashMultiset;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.BatchStatement.Type;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.BatchQueryOptions;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.TriePartitionUpdate;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.partitions.TrieBackedPartition.BYTE_COMPARABLE_VERSION;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/// Writes that [org.apache.cassandra.db.partitions.TrieWriteEncoder] builds give the same updates as the
/// [TriePartitionUpdate.Builder], and the same results through the native protocol whether
/// `trie_native_protocol_enabled` is set or not.
public class TrieWriteEncoderTest extends CQLTester
{
    private static final long TIMESTAMP = 1_000_000L;
    private static final long NOW = FBUtilities.nowInSeconds();
    private static final int[] VERSIONS = { MessagingService.VERSION_DS_24, MessagingService.VERSION_DS_23, MessagingService.VERSION_DS_21, MessagingService.VERSION_40 };

    private static StorageCompatibilityMode storageCompatibilityMode;

    private final boolean trieNativeProtocolEnabled = DatabaseDescriptor.isTrieNativeProtocolEnabled();

    /// Partition updates use the trie encoding only in storage compatibility mode NONE.
    @BeforeClass
    public static void setUpNoneModeAndNetwork()
    {
        storageCompatibilityMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        requireNetwork();
    }

    @AfterClass
    public static void restoreStorageCompatMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(storageCompatibilityMode);
    }

    @After
    public void restoreTrieNativeProtocol()
    {
        DatabaseDescriptor.setTrieNativeProtocolEnabled(trieNativeProtocolEnabled);
    }

    @Test
    public void testInsert() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, t text, b blob, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        assertSameUpdates(true, "INSERT INTO %s (pk, ck, v, t, b) VALUES (1, 2, 3, 'a', 0x00ff) USING TIMESTAMP 10");
        assertSameUpdates(true, "INSERT INTO %s (pk, ck, v) VALUES (1, 2, 3) USING TTL 100");
        assertSameUpdates(true, "INSERT INTO %s (pk, ck) VALUES (1, 2)");
        assertSameUpdates(true, "INSERT INTO %s (pk, ck, v, t) VALUES (1, 2, null, '')");
        assertSameUpdates(true, "INSERT INTO %s (pk, ck, t, v) VALUES (?, ?, ?, ?) USING TIMESTAMP ? AND TTL ?", 1, 2, "a", 3, 20L, 30);
        assertSameUpdates(true, "INSERT INTO %s (pk, ck, v, t) VALUES (?, ?, ?, ?)", 1, 2, unset(), unset());
    }

    @Test
    public void testUpdate() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, t text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        assertSameUpdates(true, "UPDATE %s USING TIMESTAMP 10 SET t = 'a', v = 3 WHERE pk = 1 AND ck = 2");
        assertSameUpdates(true, "UPDATE %s USING TTL 100 SET v = 3, s = 4 WHERE pk = 1 AND ck = 2");
        assertSameUpdates(true, "UPDATE %s SET s = 4 WHERE pk = 1");
        assertSameUpdates(true, "UPDATE %s SET v = null WHERE pk = 1 AND ck = 2");
        assertSameUpdates(true, "UPDATE %s SET v = ?, t = ? WHERE pk = ? AND ck = ?", unset(), "a", 1, 2);
        // Only unset values: the update is empty.
        assertSameUpdates(false, "UPDATE %s SET v = ?, t = ? WHERE pk = ? AND ck = ?", unset(), unset(), 1, 2);
        assertSameUpdates(true, "UPDATE %s SET v = 1 WHERE pk IN (1, 2, 3) AND ck = 4");
        assertSameUpdates(true, "UPDATE %s SET v = 1 WHERE pk = 1 AND ck IN (4, 2, 3)");
    }

    @Test
    public void testDefaultTimeToLive() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND default_time_to_live = 1000");
        assertSameUpdates(true, "INSERT INTO %s (pk, ck, v) VALUES (1, 2, 3)");
        assertSameUpdates(true, "INSERT INTO %s (pk, ck, v) VALUES (1, 2, 3) USING TTL 0");
    }

    @Test
    public void testCollectionsAndUserTypes() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int, b text)");
        createTable("CREATE TABLE %s (pk int, ck int, m map<text, int>, s set<int>, u " + type + ", " +
                    "fm frozen<map<text, int>>, fu frozen<" + type + ">, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        assertSameUpdates(true, "INSERT INTO %s (pk, ck, fm, fu) VALUES (1, 2, {'a': 1, 'b': 2}, {a: 1, b: 'x'})");
        assertSameUpdates(true, "UPDATE %s SET m['b'] = 2, m['a'] = 1, s = s + {3, 1, 2} WHERE pk = 1 AND ck = 2");
        assertSameUpdates(true, "UPDATE %s SET m = m - {'a'}, s = s - {1} WHERE pk = 1 AND ck = 2");
        assertSameUpdates(true, "UPDATE %s SET u.b = 'y', u.a = null WHERE pk = 1 AND ck = 2");
        // Setting a whole non-frozen collection deletes what it held before.
        assertSameUpdates(false, "INSERT INTO %s (pk, ck, m, s) VALUES (1, 2, {'a': 1}, {1})");
        assertSameUpdates(false, "UPDATE %s SET u = {a: 1, b: 'x'} WHERE pk = 1 AND ck = 2");
    }

    @Test
    public void testKeys() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b text, c int, d text, v int, PRIMARY KEY ((a, b), c, d)) " +
                    "WITH CLUSTERING ORDER BY (c DESC, d ASC) AND memtable = 'trie'");
        assertSameUpdates(true, "INSERT INTO %s (a, b, c, d, v) VALUES (1, 'x', 2, '', 3)");
        assertSameUpdates(true, "UPDATE %s SET v = 3 WHERE a = 1 AND b = 'x' AND c IN (1, 3, 2) AND d = 'z'");

        createTable("CREATE TABLE %s (pk text PRIMARY KEY, v int, w int) WITH memtable = 'trie'");
        assertSameUpdates(true, "INSERT INTO %s (pk, v, w) VALUES ('k', 1, 2)");
        assertSameUpdates(true, "UPDATE %s SET w = 2 WHERE pk = 'z'");
    }

    @Test
    public void testLargeValues() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a blob, t text, z blob, s set<blob>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        ByteBuffer small = ByteBuffer.wrap(new byte[]{ 1 });
        for (int length : new int[]{ 200, 300, 70_000 })
        {
            ByteBuffer large = ByteBuffer.allocate(length);
            assertSameUpdates(true, "INSERT INTO %s (pk, ck, a, t, z) VALUES (1, 2, ?, 'x', ?)", large, small);
            assertSameUpdates(true, "INSERT INTO %s (pk, ck, a, t, z) VALUES (1, 2, ?, 'x', ?)", small, large);
            assertSameUpdates(true, "UPDATE %s SET a = ?, z = ? WHERE pk = 1 AND ck IN (3, 1, 2)", large, large);
            assertSameUpdates(true, "UPDATE %s SET s = s + ?, z = ? WHERE pk = 1 AND ck = 2", set(small, large), large);
        }
    }

    /// A write too large for a mutation is refused with the same error and count of oversized mutations whether
    /// `trie_native_protocol_enabled` is set or not.
    @Test
    public void testOversizedWrite() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        ByteBuffer value = ByteBuffer.allocate((int) (IMutation.MAX_MUTATION_SIZE / 4));
        for (boolean enabled : new boolean[]{ true, false })
        {
            DatabaseDescriptor.setTrieNativeProtocolEnabled(enabled);
            PreparedStatement update = sessionNet().prepare(formatQuery("UPDATE %s SET v = ? WHERE pk = ? AND ck IN ?"));
            long oversized = CommitLog.instance.metrics.oversizedMutations.getCount();
            assertInvalid("Rejected an oversized mutation", update.bind(value, enabled ? 1 : 2, list(1, 2, 3, 4)));
            assertEquals(oversized + 1, CommitLog.instance.metrics.oversizedMutations.getCount());
            sessionNet().execute(update.bind(value, enabled ? 1 : 2, list(1, 2, 3)));
        }
        assertRowCount(execute("SELECT pk, ck FROM %s"), 6);
    }

    @Test
    public void testSinglePartitionBatch() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, w int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        assertSameBatchUpdates(true, "BEGIN UNLOGGED BATCH " +
                                     "INSERT INTO %1$s (pk, ck, v) VALUES (1, 1, 1); " +
                                     "INSERT INTO %1$s (pk, ck, v) VALUES (1, 2, 2); " +
                                     "INSERT INTO %1$s (pk, ck, v) VALUES (1, 3, 3) USING TIMESTAMP 5; " +
                                     "APPLY BATCH");
        assertSameBatchUpdates(true, "BEGIN BATCH USING TIMESTAMP 7 " +
                                     "INSERT INTO %1$s (pk, ck, v) VALUES (1, 3, 3); " +
                                     "UPDATE %1$s SET s = 9 WHERE pk = 1; " +
                                     "INSERT INTO %1$s (pk, ck, w) VALUES (1, 1, 1) USING TTL 100; " +
                                     "UPDATE %1$s SET v = 2 WHERE pk = 1 AND ck = 2; " +
                                     "APPLY BATCH");
        // Two statements write the same row, which is merged.
        assertSameBatchUpdates(false, "BEGIN UNLOGGED BATCH " +
                                      "INSERT INTO %1$s (pk, ck, v) VALUES (1, 1, 1) USING TIMESTAMP 5; " +
                                      "UPDATE %1$s USING TIMESTAMP 6 SET v = 2, w = 3 WHERE pk = 1 AND ck = 1; " +
                                      "APPLY BATCH");
    }

    @Test
    public void testMultiPartitionBatch() throws Throwable
    {
        String table1 = createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        String table2 = createTable("CREATE TABLE %s (pk int PRIMARY KEY, m map<int, int>) WITH memtable = 'trie'");
        assertSameBatchUpdates(true, "BEGIN BATCH " +
                                     "INSERT INTO " + keyspace() + '.' + table1 + " (pk, ck, v) VALUES (2, 1, 1); " +
                                     "INSERT INTO " + keyspace() + '.' + table1 + " (pk, ck, v) VALUES (1, 2, 2); " +
                                     "INSERT INTO " + keyspace() + '.' + table1 + " (pk, ck, v) VALUES (1, 1, 1); " +
                                     "UPDATE " + keyspace() + '.' + table2 + " SET m[1] = 1 WHERE pk = 1; " +
                                     "UPDATE " + keyspace() + '.' + table2 + " SET m[2] = 2 WHERE pk = 3; " +
                                     "APPLY BATCH");
        assertSameBatchUpdates(true, "BEGIN UNLOGGED BATCH " +
                                     "INSERT INTO " + keyspace() + '.' + table1 + " (pk, ck, v) VALUES (1, 1, 1); " +
                                     "INSERT INTO " + keyspace() + '.' + table1 + " (pk, ck, v) VALUES (2, 1, 1); " +
                                     "INSERT INTO " + keyspace() + '.' + table1 + " (pk, ck, v) VALUES (3, 1, 1); " +
                                     "APPLY BATCH");
    }

    @Test
    public void testWritesThroughNativeProtocol() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int, b text)");
        String schema = "CREATE TABLE %s (pk int, ck int, s text static, v int, m map<text, int>, l list<int>, u " + type + ", " +
                        "PRIMARY KEY (pk, ck)) WITH memtable = 'trie'";
        String enabled = createTable(schema);
        String disabled = createTable(schema);

        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        writeWorkload(enabled);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(false);
        writeWorkload(disabled);

        String select = "SELECT pk, ck, s, v, m, l, u, writetime(v), writetime(s) FROM " + keyspace() + ".%s";
        assertRows(execute(String.format(select, enabled) + " WHERE pk = 1 AND ck = 1"),
                   row(1, 1, "s1", 11, map("a", 1, "b", 2), null, null, 100L, 101L));
        assertRows(execute(String.format(select, enabled) + " WHERE pk = 3"),
                   row(3, 0, null, 30, null, null, userType("a", 5, "b", "x"), 300L, null),
                   row(3, 1, null, 31, null, list(9), null, 300L, null),
                   row(3, 2, null, 32, null, list(7, 8), null, 300L, null));
        assertTrue(execute(String.format("SELECT ttl(v) FROM " + keyspace() + ".%s WHERE pk = 1 AND ck = 2", enabled)).one().getInt("ttl(v)") > 0);

        for (boolean flushed : new boolean[]{ false, true })
        {
            if (flushed)
            {
                flush(KEYSPACE, enabled);
                flush(KEYSPACE, disabled);
            }
            List<String> enabledRows = rows(String.format("SELECT pk, ck, s, v, m, l, u, writetime(v) FROM " + keyspace() + ".%s", enabled));
            List<String> disabledRows = rows(String.format("SELECT pk, ck, s, v, m, l, u, writetime(v) FROM " + keyspace() + ".%s", disabled));
            assertEquals(disabledRows, enabledRows);
            assertEquals(8, enabledRows.size());
        }
    }

    private void writeWorkload(String table)
    {
        String name = keyspace() + '.' + table;
        PreparedStatement insert = sessionNet().prepare("INSERT INTO " + name + " (pk, ck, s, v, m) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?");
        PreparedStatement update = sessionNet().prepare("UPDATE " + name + " USING TTL ? AND TIMESTAMP 102 SET v = ? WHERE pk = ? AND ck = ?");
        PreparedStatement append = sessionNet().prepare("UPDATE " + name + " USING TIMESTAMP 300 SET v = ?, l = l + ? WHERE pk = ? AND ck = ?");
        PreparedStatement field = sessionNet().prepare("UPDATE " + name + " USING TIMESTAMP 300 SET v = ?, u.a = ?, u.b = ? WHERE pk = ? AND ck = ?");

        sessionNet().execute(insert.bind(1, 1, "s0", 11, map("a", 1, "b", 2), 100L));
        sessionNet().execute(update.bind(1000, 12, 1, 2));
        sessionNet().execute("UPDATE " + name + " USING TIMESTAMP 101 SET s = 's1' WHERE pk = 1");
        sessionNet().execute("INSERT INTO " + name + " (pk, ck, v) VALUES (2, 1, 21) USING TIMESTAMP 200");

        com.datastax.driver.core.BatchStatement unsorted = new com.datastax.driver.core.BatchStatement(Type.UNLOGGED);
        unsorted.add(append.bind(32, list(7, 8), 3, 2));
        unsorted.add(field.bind(30, 5, "x", 3, 0));
        unsorted.add(append.bind(31, list(9), 3, 1));
        sessionNet().execute(unsorted);

        com.datastax.driver.core.BatchStatement logged = new com.datastax.driver.core.BatchStatement(Type.LOGGED);
        logged.add(insert.bind(4, 1, null, 41, null, 400L));
        logged.add(insert.bind(5, 1, "s5", 51, map("c", 3), 500L));
        sessionNet().execute(logged);
    }

    private List<String> rows(String query) throws Throwable
    {
        List<String> rows = new ArrayList<>();
        for (UntypedResultSet.Row row : execute(query))
        {
            StringBuilder values = new StringBuilder();
            for (ColumnSpecification column : row.getColumns())
            {
                ByteBuffer value = row.getBlob(column.name.toString());
                values.append(value == null ? "null" : ByteBufferUtil.bytesToHex(value)).append(' ');
            }
            rows.add(values.toString());
        }
        Collections.sort(rows);
        return rows;
    }

    @Test
    public void testInvalidValuesRejected() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        for (boolean enabled : new boolean[]{ true, false })
        {
            DatabaseDescriptor.setTrieNativeProtocolEnabled(enabled);
            PreparedStatement insert = sessionNet().prepare(formatQuery("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TTL ?"));
            assertInvalid("Invalid null value in condition for column pk", insert.bind(null, 1, 1, 0));
            assertInvalid("Invalid null value in condition for column ck", insert.bind(1, null, 1, 0));
            assertInvalid("A TTL must be greater or equal to 0, but was -1", insert.bind(1, 1, 1, -1));
            assertInvalid("Expected 4 or 0 byte int (3)", insert.bind().setBytesUnsafe(0, ByteBuffer.wrap(new byte[3]))
                                                             .setInt(1, 1).setInt(2, 1).setInt(3, 0));
            assertInvalid("Expected 4 or 0 byte int (3)", insert.bind().setInt(0, 1).setInt(1, 1)
                                                             .setBytesUnsafe(2, ByteBuffer.wrap(new byte[3])).setInt(3, 0));
        }
        assertEmpty(execute("SELECT * FROM %s"));
    }

    @Test
    public void testIndexedInetVarintAndDecimalWithDirectEncoder() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (pk int, ck int, ip inet, bi varint, dec decimal, payload blob, "
                                   + "PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        createIndex("CREATE INDEX ON %s(ip) USING 'sai'");
        createIndex("CREATE INDEX ON %s(bi) USING 'sai'");
        createIndex("CREATE INDEX ON %s(dec) USING 'sai'");

        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        String name = keyspace() + '.' + table;
        PreparedStatement insert = sessionNet().prepare(
            "INSERT INTO " + name + " (pk, ck, ip, bi, dec, payload) VALUES (?, ?, ?, ?, ?, ?)");

        InetAddress ipv4 = InetAddress.getByName("10.20.30.40");
        InetAddress ipv6 = InetAddress.getByName("2001:db8::42");
        BigInteger bi1 = new BigInteger("123456789012345678901234567890");
        BigInteger bi2 = new BigInteger("-98765432109876543210");
        BigDecimal dec1 = new BigDecimal("12345.6789");
        BigDecimal dec2 = new BigDecimal("-0.00042");
        ByteBuffer bigBlob = ByteBuffer.allocate(8192);
        for (int i = 0; i < 8192; i++)
            bigBlob.put(i, (byte) (i & 0xFF));

        sessionNet().execute(insert.bind(1, 1, ipv4, bi1, dec1, bigBlob.duplicate()));
        sessionNet().execute(insert.bind(2, 1, ipv6, bi2, dec2, bigBlob.duplicate()));

        for (int pass = 0; pass < 2; pass++)
        {
            if (pass == 1)
                flush();
            assertRows(execute("SELECT pk FROM %s WHERE ip = ?", ipv4), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE ip = ?", ipv6), row(2));
            assertRows(execute("SELECT pk FROM %s WHERE bi = ?", bi1), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE bi = ?", bi2), row(2));
            assertRows(execute("SELECT pk FROM %s WHERE dec = ?", dec1), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE dec = ?", dec2), row(2));
        }
    }

    private void assertInvalid(String message, com.datastax.driver.core.Statement statement)
    {
        try
        {
            sessionNet().execute(statement);
            fail("Expected " + message);
        }
        catch (InvalidQueryException e)
        {
            assertTrue(e.getMessage(), e.getMessage().contains(message));
        }
    }

    /// Asserts the statement gives the same mutations with its rows recorded as without, and whether their updates
    /// are written by the encoder.
    private void assertSameUpdates(boolean written, String query, Object... values) throws IOException
    {
        ClientState state = ClientState.forInternalCalls();
        ModificationStatement statement = (ModificationStatement) QueryProcessor.parseStatement(formatQuery(query), state);
        QueryOptions options = QueryProcessor.makeInternalOptionsWithNowInSec(statement, NOW, values);
        Dispatcher.RequestTime requestTime = Dispatcher.RequestTime.forImmediateExecution();
        List<ByteBuffer> keys = statement.buildPartitionKeyNames(options, state);

        SingleTableUpdatesCollector expected = new SingleTableUpdatesCollector(statement.metadata, statement.updatedColumns(), HashMultiset.create(keys));
        statement.addUpdates(expected, keys, state, options, false, TIMESTAMP, NOW, requestTime);
        SingleTableUpdatesCollector actual = new SingleTableUpdatesCollector(statement.metadata, statement.updatedColumns(), keys.size());
        statement.addUpdates(actual, keys, state, options, false, TIMESTAMP, NOW, requestTime);

        assertSameMutations(written, expected.toMutations(state), actual.toMutations(state));
    }

    private void assertSameBatchUpdates(boolean written, String query) throws IOException
    {
        ClientState state = ClientState.forInternalCalls();
        CQLStatement statement = QueryProcessor.parseStatement(String.format(query, keyspace() + '.' + currentTable()), state);
        BatchStatement batch = (BatchStatement) statement;
        BatchQueryOptions options = BatchQueryOptions.withoutPerStatementVariables(QueryOptions.forInternalCalls(Collections.emptyList()));
        Dispatcher.RequestTime requestTime = Dispatcher.RequestTime.forImmediateExecution();

        assertSameMutations(written,
                            batch.getMutations(state, options, false, TIMESTAMP, NOW, requestTime),
                            batch.getMutations(state, options, false, TIMESTAMP, NOW, requestTime, true));
    }

    private static void assertSameMutations(boolean written, List<? extends IMutation> expected, List<? extends IMutation> actual) throws IOException
    {
        assertEquals(expected.size(), actual.size());
        Map<DecoratedKey, Mutation> actualByKey = new HashMap<>();
        for (IMutation mutation : actual)
            actualByKey.put(mutation.key(), (Mutation) mutation);

        for (IMutation expectedMutation : expected)
        {
            Mutation actualMutation = actualByKey.get(expectedMutation.key());
            assertNotNull(actualMutation);
            assertEquals(expectedMutation.getTableIds(), actualMutation.getTableIds());
            for (PartitionUpdate expectedUpdate : expectedMutation.getPartitionUpdates())
            {
                TriePartitionUpdate actualUpdate = (TriePartitionUpdate) actualMutation.getPartitionUpdate(expectedUpdate.metadata());
                assertSameUpdate(expectedUpdate, actualUpdate);
                assertEquals(written, actualUpdate.serializedAsMutation() != null);
                // The written trie has the layout of the trie the serializer writes for the update built in memory.
                for (int version : VERSIONS)
                    assertArrayEquals(serialize(expectedUpdate, version), serialize(actualUpdate, version));
            }

            for (int version : VERSIONS)
            {
                byte[] serialized;
                try (DataOutputBuffer out = new DataOutputBuffer())
                {
                    Mutation.serializer.serialize(actualMutation, out, version);
                    serialized = out.toByteArray();
                }
                assertEquals(serialized.length, Mutation.serializer.serializedSize(actualMutation, version));
                Mutation read;
                try (DataInputBuffer in = new DataInputBuffer(serialized))
                {
                    read = Mutation.serializer.deserialize(in, version);
                }
                for (PartitionUpdate expectedUpdate : expectedMutation.getPartitionUpdates())
                    assertSameContent(expectedUpdate, read.getPartitionUpdate(expectedUpdate.metadata()));
            }
        }
    }

    private static byte[] serialize(PartitionUpdate update, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            PartitionUpdate.serializer.serialize(update, out, version);
            return out.toByteArray();
        }
    }

    private static void assertSameUpdate(PartitionUpdate expected, TriePartitionUpdate actual)
    {
        assertSameContent(expected, actual);
        assertEquals(expected.columns(), actual.columns());
        assertEquals(expected.stats(), actual.stats());
        assertEquals(expected.rowCount(), actual.rowCount());
        assertEquals(expected.affectedRowCount(), actual.affectedRowCount());
        assertEquals(expected.affectedColumnCount(), actual.affectedColumnCount());
        assertEquals(expected.rowsColumnCount(), actual.rowsColumnCount());
        assertEquals(expected.dataSize(), actual.dataSize());
        assertEquals(expected.isEmpty(), actual.isEmpty());
        assertEquals(entries(expected), entries(actual));
    }

    private static void assertSameContent(PartitionUpdate expected, PartitionUpdate actual)
    {
        assertEquals(expected.partitionKey(), actual.partitionKey());
        assertEquals(expected.partitionLevelDeletion(), actual.partitionLevelDeletion());
        assertEquals(expected.deletionInfo(), actual.deletionInfo());
        assertEquals(expected.staticRow(), actual.staticRow());
        List<String> expectedRows = new ArrayList<>();
        for (Row row : expected.rows())
            expectedRows.add(row.toString(expected.metadata(), true));
        List<String> actualRows = new ArrayList<>();
        for (Row row : actual.rows())
            actualRows.add(row.toString(actual.metadata(), true));
        assertEquals(expectedRows, actualRows);
    }

    /// The content of the update's trie by key, cells given by their timestamp, TTL, local deletion time and value.
    private static List<String> entries(PartitionUpdate update)
    {
        List<String> entries = new ArrayList<>();
        for (Map.Entry<ByteComparable.Preencoded, Object> entry : TriePartitionUpdate.asMergableTrieWithoutPartitionPrefix(update).contentOnlyTrie().entrySet())
        {
            Object content = entry.getValue();
            String value;
            if (content instanceof CellData)
            {
                CellData<?, ?> cell = (CellData<?, ?>) content;
                value = cell.timestamp() + "/" + cell.ttl() + '/' + cell.localDeletionTime() + '/' + ByteBufferUtil.bytesToHex(cell.buffer());
            }
            else
            {
                value = String.valueOf(content);
            }
            entries.add(entry.getKey().byteComparableAsString(BYTE_COMPARABLE_VERSION) + '=' + value);
        }
        return entries;
    }
}
