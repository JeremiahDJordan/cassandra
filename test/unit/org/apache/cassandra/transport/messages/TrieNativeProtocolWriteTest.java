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

package org.apache.cassandra.transport.messages;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryEvents;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.guardrails.GuardrailViolatedException;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.TriePartitionUpdate;
import org.apache.cassandra.db.partitions.TriePartitionUpdateSerializer;
import org.apache.cassandra.db.partitions.TriePartitionUpdateValidator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.InMemoryTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieWriter;
import org.apache.cassandra.db.tries.OnDiskTrieValidator;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.PreparedQueryNotFoundException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.transport.ProtocolException;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MD5Digest;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TrieNativeProtocolWriteTest extends CQLTester
{
    private boolean prevTrieNativeProtocol;

    @BeforeClass
    public static void setupNetwork()
    {
        requireNetwork();
    }

    @Before
    public void saveFlags()
    {
        prevTrieNativeProtocol = DatabaseDescriptor.isTrieNativeProtocolEnabled();
    }

    @After
    public void restoreFlags()
    {
        DatabaseDescriptor.setTrieNativeProtocolEnabled(prevTrieNativeProtocol);
    }

    private QueryState newTrieQueryState(boolean trieNegotiated)
    {
        ClientState clientState = ClientState.forExternalCalls(new InetSocketAddress("127.0.0.1", 9042));
        clientState.setTrieFormatEnabled(trieNegotiated);
        clientState.setKeyspace(keyspace());
        return new QueryState(clientState);
    }

    private ResultMessage.Prepared prepareWithState(String cql, QueryState state)
    {
        PrepareMessage msg = new PrepareMessage(cql, keyspace());
        Message.Response resp = msg.maybeExecuteAsync(state, Dispatcher.RequestTime.forImmediateExecution(), false).syncUninterruptibly().getNow();
        assertTrue(resp instanceof ResultMessage.Prepared);
        return (ResultMessage.Prepared) resp;
    }

    private byte[] serializeUpdate(TriePartitionUpdate update) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            TriePartitionUpdateSerializer.serialize(update, out, MessagingService.VERSION_DS_23);
            return out.toByteArray();
        }
    }

    private TriePartitionUpdate buildTrieUpdate(TableMetadata meta, int pk, Row... rows)
    {
        return buildTrieUpdate(meta, pk, DeletionTime.LIVE, rows);
    }

    private TriePartitionUpdate buildTrieUpdate(TableMetadata meta, int pk, DeletionTime partDel, Row... rows)
    {
        DecoratedKey dk = meta.partitioner.decorateKey(ByteBufferUtil.bytes(pk));
        PartitionUpdate.Builder builder = TriePartitionUpdate.FACTORY.builder(meta, dk, meta.regularAndStaticColumns(), Math.max(1, rows.length));
        if (!partDel.isLive())
            builder.addPartitionDeletion(partDel);
        for (Row r : rows)
            builder.add(r);
        return (TriePartitionUpdate) builder.build();
    }

    private static byte[] payload(TrieMutationMessage.Entry entry)
    {
        return Arrays.copyOfRange(entry.rawFramedBytes, entry.payloadOffset, entry.payloadOffset + entry.payloadLength);
    }

    private static TrieMutationMessage.Entry decodeEntry(ResultMessage.Prepared prepared, TableMetadata meta, byte[] payload)
    {
        TrieMutationMessage.Entry entry = new TrieMutationMessage.Entry(prepared.statementId,
                                                                        prepared.metadata.trieWriteTemplate.templateSchemaFingerprint,
                                                                        meta.id.asUUID(),
                                                                        payload);
        TrieMutationMessage msg = new TrieMutationMessage(ConsistencyLevel.ONE, 0, 0L, 0L, null, Collections.singletonList(entry));
        ByteBuf buf = Unpooled.buffer();
        try
        {
            TrieMutationMessage.codec.encode(msg, buf, ProtocolVersion.V5);
            TrieMutationMessage.Entry decoded = TrieMutationMessage.codec.decode(buf, ProtocolVersion.V5).entries.get(0);
            assertTrue(decoded.hasMutationPrefix);
            return decoded;
        }
        finally
        {
            buf.release();
        }
    }

    private static TriePartitionUpdateValidator.ValidatedEntry validate(TrieMutationMessage.Entry entry,
                                                                        TableMetadata meta,
                                                                        ResultMessage.Prepared prepared,
                                                                        QueryState state,
                                                                        long serverTs,
                                                                        boolean hasClientTs)
    {
        return TriePartitionUpdateValidator.validateAndRelocate(entry.rawFramedBytes, entry.payloadOffset, entry.payloadLength, entry.claimMutationPrefix(),
                                                                meta, prepared.metadata.trieWriteTemplate, state.getClientState(),
                                                                serverTs, FBUtilities.nowInSeconds(), hasClientTs, false);
    }

    private static byte[] serializeMutation(Mutation mutation, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Mutation.serializer.serialize(mutation, out, version);
            return out.toByteArray();
        }
    }

    private static Row liveRow(ColumnMetadata column, int ck, long ts, int value)
    {
        Row.Builder rb = BTreeRow.unsortedBuilder();
        rb.newRow(Clustering.make(ByteBufferUtil.bytes(ck)));
        rb.addPrimaryKeyLivenessInfo(LivenessInfo.create(ts, FBUtilities.nowInSeconds()));
        rb.addCell(BufferCell.live(column, ts, ByteBufferUtil.bytes(value)));
        return rb.build();
    }

    private void executeTrieMutation(TrieMutationMessage msg, QueryState state)
    {
        Message.Response resp = msg.maybeExecuteAsync(state, Dispatcher.RequestTime.forImmediateExecution(), false).syncUninterruptibly().getNow();
        assertTrue(resp instanceof ResultMessage.Void);
    }

    @Test
    public void testPrepareTemplateAttachmentAndExclusions()
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v int, m map<text, int>, PRIMARY KEY (pk, ck))");
        String tbl = currentTable();
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, c counter)");
        String counterTbl = currentTable();

        QueryState offState = newTrieQueryState(true);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(false);
        ResultMessage.Prepared disabledResp = prepareWithState("INSERT INTO " + tbl + " (pk, ck, v) VALUES (?, ?, ?)", offState);
        assertNull("Template must be omitted when feature flag is off", disabledResp.metadata.trieWriteTemplate);

        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        QueryState nonNegState = newTrieQueryState(false);
        ResultMessage.Prepared nonNegResp = prepareWithState("INSERT INTO " + tbl + " (pk, ck, v) VALUES (?, ?, ?)", nonNegState);
        assertNull("Template must be omitted when TRIE_FORMAT=1 is not negotiated", nonNegResp.metadata.trieWriteTemplate);

        QueryState onState = newTrieQueryState(true);
        ResultMessage.Prepared insertResp = prepareWithState("INSERT INTO " + tbl + " (pk, ck, s, v, m) VALUES (?, ?, ?, ?, ?) USING TTL ?", onState);
        TrieWriteTemplate insertTpl = insertResp.metadata.trieWriteTemplate;
        assertNotNull("Eligible INSERT must attach TrieWriteTemplate", insertTpl);
        assertEquals(TrieWriteTemplate.KIND_INSERT, insertTpl.statementKind);
        assertEquals(1, insertTpl.pkBindIndexes.length);
        assertEquals(1, insertTpl.ckBindIndexes.length);
        assertEquals(5, insertTpl.ttlBindIndex);
        assertEquals(-1, insertTpl.timestampBindIndex);
        assertEquals(3, insertTpl.columnBindings.size());

        // Codec round-trip of ResultMessage.Prepared carrying FLAG_HAS_TRIE_WRITE_TEMPLATE (0x10).
        ByteBuf buf = Unpooled.buffer();
        try
        {
            int expected = ResultMessage.codec.encodedSize(insertResp, ProtocolVersion.V5);
            ResultMessage.codec.encode(insertResp, buf, ProtocolVersion.V5);
            assertEquals(expected, buf.readableBytes());
            ResultMessage.Prepared decoded = (ResultMessage.Prepared) ResultMessage.codec.decode(buf, ProtocolVersion.V5);
            assertEquals(0, buf.readableBytes());
            assertEquals(insertTpl, decoded.metadata.trieWriteTemplate);
            assertTrue(!decoded.metadata.trieWriteTemplate.columnBindings.get(0).columnName.isEmpty());
        }
        finally
        {
            buf.release();
        }

        // Unsupported statements must NOT attach a template.
        assertNull("LWT must not attach template",
                   prepareWithState("INSERT INTO " + tbl + " (pk, ck, v) VALUES (?, ?, ?) IF NOT EXISTS", onState).metadata.trieWriteTemplate);
        assertNull("Literal column value must not attach template",
                   prepareWithState("INSERT INTO " + tbl + " (pk, ck, v) VALUES (?, ?, 7)", onState).metadata.trieWriteTemplate);
        assertNull("Counter update must not attach template",
                   prepareWithState("UPDATE " + counterTbl + " SET c = c + ? WHERE pk = ?", onState).metadata.trieWriteTemplate);
        assertNull("Map element update must not attach template",
                   prepareWithState("UPDATE " + tbl + " SET m[?] = ? WHERE pk = ? AND ck = ?", onState).metadata.trieWriteTemplate);
        assertNull("Range delete must not attach template",
                   prepareWithState("DELETE FROM " + tbl + " WHERE pk = ? AND ck > ?", onState).metadata.trieWriteTemplate);
    }

    @Test
    public void testTrieMutationMessageCodecRoundTrip()
    {
        MD5Digest id1 = MD5Digest.compute("stmt-1");
        MD5Digest id2 = MD5Digest.compute("stmt-2");
        UUID tableId = UUID.randomUUID();
        List<TrieMutationMessage.Entry> entries = Arrays.asList(
            new TrieMutationMessage.Entry(id1, 0x1122334455667788L, tableId, new byte[]{ 1, 2, 3 }),
            new TrieMutationMessage.Entry(id2, -42L, tableId, new byte[]{ 9, 8, 7, 6 })
        );
        int flags = TrieMutationMessage.FLAG_HAS_CLIENT_TIMESTAMP
                    | TrieMutationMessage.FLAG_HAS_NOW_IN_SEC
                    | TrieMutationMessage.FLAG_LOGGED_BATCH;
        TrieMutationMessage msg = new TrieMutationMessage(ConsistencyLevel.LOCAL_QUORUM,
                                                          flags,
                                                          123456789L,
                                                          1700000000L,
                                                          null,
                                                          entries);
        ByteBuf buf = Unpooled.buffer();
        try
        {
            int expected = TrieMutationMessage.codec.encodedSize(msg, ProtocolVersion.V5);
            TrieMutationMessage.codec.encode(msg, buf, ProtocolVersion.V5);
            assertEquals(expected, buf.readableBytes());
            TrieMutationMessage decoded = TrieMutationMessage.codec.decode(buf, ProtocolVersion.V5);
            assertEquals(0, buf.readableBytes());
            assertEquals(ConsistencyLevel.LOCAL_QUORUM, decoded.consistency);
            assertEquals(flags, decoded.flags);
            assertEquals(123456789L, decoded.defaultTimestamp);
            assertEquals(1700000000L, decoded.nowInSec);
            assertNull(decoded.serialConsistency);
            assertEquals(2, decoded.entries.size());
            assertEquals(id1, decoded.entries.get(0).statementId);
            assertEquals(0x1122334455667788L, decoded.entries.get(0).templateSchemaFingerprint);
            assertArrayEquals(new byte[]{ 1, 2, 3 }, payload(decoded.entries.get(0)));
            assertArrayEquals(new byte[]{ 9, 8, 7, 6 }, payload(decoded.entries.get(1)));
        }
        finally
        {
            buf.release();
        }
    }

    @Test
    public void testEndToEndInsertUpdateDeleteComplexTtlAndRelocation() throws Throwable
    {
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v int, m map<text, int>, PRIMARY KEY (pk, ck))");
        TableMetadata meta = currentTableMetadata();
        ColumnMetadata colS = meta.getColumn(ByteBufferUtil.bytes("s"));
        ColumnMetadata colV = meta.getColumn(ByteBufferUtil.bytes("v"));
        ColumnMetadata colM = meta.getColumn(ByteBufferUtil.bytes("m"));
        QueryState state = newTrieQueryState(true);

        // 1. INSERT with placeholder timestamp=0 (relocated to server timestamp) + complex map overwrite + TTL.
        ResultMessage.Prepared prepInsert = prepareWithState(
            "INSERT INTO " + currentTable() + " (pk, ck, s, v, m) VALUES (?, ?, ?, ?, ?) USING TTL ?", state);
        assertNotNull(prepInsert.metadata.trieWriteTemplate);

        long baseTs = 100L; // placeholder client ts -> must relocate to serverTs
        long baseNow = 1000L; // placeholder client nowInSec -> must relocate to serverNowInSec
        int ttl = 3600;

        Row staticRow = BTreeRow.singleCellRow(Clustering.STATIC_CLUSTERING,
                                               BufferCell.expiring(colS, baseTs, ttl, baseNow, ByteBufferUtil.bytes("st-val")));
        Row.Builder rb = BTreeRow.unsortedBuilder();
        rb.newRow(Clustering.make(ByteBufferUtil.bytes(10)));
        rb.addPrimaryKeyLivenessInfo(LivenessInfo.withExpirationTime(baseTs, ttl, baseNow + ttl));
        rb.addCell(BufferCell.expiring(colV, baseTs, ttl, baseNow, ByteBufferUtil.bytes(42)));
        rb.addComplexDeletion(colM, DeletionTime.build(baseTs - 1L, baseNow));
        rb.addCell(BufferCell.expiring(colM, baseTs, ttl, baseNow, ByteBufferUtil.bytes(7), CellPath.create(ByteBufferUtil.bytes("k1"))));
        Row regularRow = rb.build();

        long beforeUs = ClientState.getTimestamp();
        byte[] insertBytes = serializeUpdate(buildTrieUpdate(meta, 1, staticRow, regularRow));
        TrieMutationMessage.Entry insertEntry = new TrieMutationMessage.Entry(
            prepInsert.statementId, prepInsert.metadata.trieWriteTemplate.templateSchemaFingerprint, meta.id.asUUID(), insertBytes);
        executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE, 0, 0L, 0L, null, Collections.singletonList(insertEntry)), state);

        UntypedResultSet rs = execute("SELECT pk, ck, s, v, m, WRITETIME(v) AS wt, TTL(v) AS vttl FROM %s WHERE pk = 1");
        assertEquals(1, rs.size());
        UntypedResultSet.Row r = rs.one();
        assertEquals(10, r.getInt("ck"));
        assertEquals("st-val", r.getString("s"));
        assertEquals(42, r.getInt("v"));
        Map<String, Integer> mapVal = r.getMap("m", UTF8Type.instance, Int32Type.instance);
        assertEquals(Collections.singletonMap("k1", 7), mapVal);
        assertTrue("Timestamp must have been relocated to server time", r.getLong("wt") >= beforeUs);
        assertTrue("TTL must remain positive after nowInSec relocation", r.getInt("vttl") > 3500 && r.getInt("vttl") <= 3600);

        // 1b. Empty complex overwrite (SET m = {}) with server-assigned timestamp must relocate deletion to serverTs - 1.
        ResultMessage.Prepared prepClearMap = prepareWithState("UPDATE " + currentTable() + " SET m = ? WHERE pk = ? AND ck = ?", state);
        assertNotNull(prepClearMap.metadata.trieWriteTemplate);
        Row.Builder clearMb = BTreeRow.unsortedBuilder();
        clearMb.newRow(Clustering.make(ByteBufferUtil.bytes(10)));
        clearMb.addComplexDeletion(colM, DeletionTime.build(baseTs - 1L, baseNow));
        byte[] clearMapBytes = serializeUpdate(buildTrieUpdate(meta, 1, clearMb.build()));
        long fixedServerTs = 5_000_000L;
        TriePartitionUpdateValidator.ValidatedEntry clearValidated = TriePartitionUpdateValidator.validateAndRelocate(
            clearMapBytes, meta, prepClearMap.metadata.trieWriteTemplate, state.getClientState(), fixedServerTs, FBUtilities.nowInSeconds(), false, false);
        assertEquals("Empty complex overwrite must relocate to serverTs - 1", fixedServerTs - 1L, clearValidated.relocatedStats.minTimestamp);
        TrieMutationMessage.Entry clearMapEntry = new TrieMutationMessage.Entry(
            prepClearMap.statementId, prepClearMap.metadata.trieWriteTemplate.templateSchemaFingerprint, meta.id.asUUID(), clearMapBytes);
        executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE, 0, 0L, 0L, null, Collections.singletonList(clearMapEntry)), state);
        UntypedResultSet afterClear = execute("SELECT m FROM %s WHERE pk = 1 AND ck = 10");
        assertNull("Map should be cleared by empty complex overwrite", afterClear.one().getMap("m", UTF8Type.instance, Int32Type.instance));

        // 2. UPDATE with explicit client timestamp.
        ResultMessage.Prepared prepUpdate = prepareWithState("UPDATE " + currentTable() + " SET v = ? WHERE pk = ? AND ck = ?", state);
        assertNotNull(prepUpdate.metadata.trieWriteTemplate);
        long explicitTs = r.getLong("wt") + 1000L;
        Row.Builder ub = BTreeRow.unsortedBuilder();
        ub.newRow(Clustering.make(ByteBufferUtil.bytes(10)));
        ub.addCell(BufferCell.live(colV, explicitTs, ByteBufferUtil.bytes(99)));
        byte[] updateBytes = serializeUpdate(buildTrieUpdate(meta, 1, ub.build()));
        TrieMutationMessage.Entry updateEntry = new TrieMutationMessage.Entry(
            prepUpdate.statementId, prepUpdate.metadata.trieWriteTemplate.templateSchemaFingerprint, meta.id.asUUID(), updateBytes);
        executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE,
                                                    TrieMutationMessage.FLAG_HAS_CLIENT_TIMESTAMP,
                                                    explicitTs,
                                                    0L,
                                                    null,
                                                    Collections.singletonList(updateEntry)),
                            state);
        assertRows(execute("SELECT v, WRITETIME(v) FROM %s WHERE pk = 1 AND ck = 10"), row(99, explicitTs));

        // 3. Point row DELETE.
        ResultMessage.Prepared prepRowDel = prepareWithState("DELETE FROM " + currentTable() + " WHERE pk = ? AND ck = ?", state);
        assertNotNull(prepRowDel.metadata.trieWriteTemplate);
        long delTs = explicitTs + 1000L;
        Row.Builder db = BTreeRow.unsortedBuilder();
        db.newRow(Clustering.make(ByteBufferUtil.bytes(10)));
        db.addRowDeletion(Row.Deletion.regular(DeletionTime.build(delTs, FBUtilities.nowInSeconds())));
        byte[] delBytes = serializeUpdate(buildTrieUpdate(meta, 1, db.build()));
        TrieMutationMessage.Entry delEntry = new TrieMutationMessage.Entry(
            prepRowDel.statementId, prepRowDel.metadata.trieWriteTemplate.templateSchemaFingerprint, meta.id.asUUID(), delBytes);
        executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE,
                                                    TrieMutationMessage.FLAG_HAS_CLIENT_TIMESTAMP,
                                                    delTs,
                                                    0L,
                                                    null,
                                                    Collections.singletonList(delEntry)),
                            state);
        assertEmpty(execute("SELECT ck, v FROM %s WHERE pk = 1 AND ck = 10"));
        assertRows(execute("SELECT pk, s, ck, v FROM %s WHERE pk = 1"), row(1, "st-val", null, null));

        // 4. Partition DELETE clears static row too.
        ResultMessage.Prepared prepPartDel = prepareWithState("DELETE FROM " + currentTable() + " WHERE pk = ?", state);
        assertNotNull(prepPartDel.metadata.trieWriteTemplate);
        long partDelTs = delTs + 1000L;
        byte[] partDelBytes = serializeUpdate(buildTrieUpdate(meta, 1, DeletionTime.build(partDelTs, FBUtilities.nowInSeconds())));
        TrieMutationMessage.Entry partDelEntry = new TrieMutationMessage.Entry(
            prepPartDel.statementId, prepPartDel.metadata.trieWriteTemplate.templateSchemaFingerprint, meta.id.asUUID(), partDelBytes);
        executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE,
                                                    TrieMutationMessage.FLAG_HAS_CLIENT_TIMESTAMP,
                                                    partDelTs,
                                                    0L,
                                                    null,
                                                    Collections.singletonList(partDelEntry)),
                            state);
        assertEmpty(execute("SELECT pk, s FROM %s WHERE pk = 1"));
    }

    @Test
    public void testTableWithoutClusteringAndMultiTablePreSerializedMutationCache() throws Throwable
    {
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        String t1 = currentTable();
        TableMetadata meta1 = currentTableMetadata();

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, w text)");
        String t2 = currentTable();
        TableMetadata meta2 = currentTableMetadata();

        QueryState state = newTrieQueryState(true);
        ResultMessage.Prepared p1 = prepareWithState("INSERT INTO " + t1 + " (pk, v) VALUES (?, ?)", state);
        ResultMessage.Prepared p2 = prepareWithState("INSERT INTO " + t2 + " (pk, w) VALUES (?, ?)", state);
        assertNotNull(p1.metadata.trieWriteTemplate);
        assertNotNull(p2.metadata.trieWriteTemplate);

        long ts = ClientState.getTimestamp();
        Row.Builder r1 = BTreeRow.unsortedBuilder();
        r1.newRow(Clustering.EMPTY);
        r1.addPrimaryKeyLivenessInfo(LivenessInfo.create(ts, FBUtilities.nowInSeconds()));
        r1.addCell(BufferCell.live(meta1.getColumn(ByteBufferUtil.bytes("v")), ts, ByteBufferUtil.bytes(111)));
        byte[] bytes1 = serializeUpdate(buildTrieUpdate(meta1, 5, r1.build()));

        Row.Builder r2 = BTreeRow.unsortedBuilder();
        r2.newRow(Clustering.EMPTY);
        r2.addPrimaryKeyLivenessInfo(LivenessInfo.create(ts, FBUtilities.nowInSeconds()));
        r2.addCell(BufferCell.live(meta2.getColumn(ByteBufferUtil.bytes("w")), ts, ByteBufferUtil.bytes("hello")));
        byte[] bytes2 = serializeUpdate(buildTrieUpdate(meta2, 5, r2.build()));

        // Verify buildPreSerializedMutation produces byte-for-byte valid VERSION_DS_23 Mutation wire format
        // that round-trips cleanly via Mutation.serializer.deserialize.
        TriePartitionUpdateValidator.ValidatedEntry v1 = TriePartitionUpdateValidator.validateAndRelocate(
            bytes1, meta1, p1.metadata.trieWriteTemplate, state.getClientState(), ts, FBUtilities.nowInSeconds(), true, false);
        TriePartitionUpdateValidator.ValidatedEntry v2 = TriePartitionUpdateValidator.validateAndRelocate(
            bytes2, meta2, p2.metadata.trieWriteTemplate, state.getClientState(), ts, FBUtilities.nowInSeconds(), true, false);
        Mutation preSerialized = TriePartitionUpdateValidator.buildPreSerializedMutation(keyspace(), v1.key, Arrays.asList(v1, v2));

        byte[] serializedBytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Mutation.serializer.serialize(preSerialized, out, MessagingService.VERSION_DS_23);
            serializedBytes = out.toByteArray();
        }
        assertEquals(serializedBytes.length, Mutation.serializer.serializedSize(preSerialized, MessagingService.VERSION_DS_23));
        try (DataInputBuffer in = new DataInputBuffer(serializedBytes))
        {
            Mutation roundTripped = Mutation.serializer.deserialize(in, MessagingService.VERSION_DS_23);
            assertEquals(2, roundTripped.getTableIds().size());
            assertNotNull(roundTripped.getPartitionUpdate(meta1));
            assertNotNull(roundTripped.getPartitionUpdate(meta2));
        }

        // Pre-DS_21 peer serialization must fall back cleanly to BTree wire format and round-trip.
        byte[] legacyPeerBytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Mutation.serializer.serialize(preSerialized, out, MessagingService.VERSION_40);
            legacyPeerBytes = out.toByteArray();
        }
        assertEquals(legacyPeerBytes.length, Mutation.serializer.serializedSize(preSerialized, MessagingService.VERSION_40));
        try (DataInputBuffer in = new DataInputBuffer(legacyPeerBytes))
        {
            Mutation legacyRt = Mutation.serializer.deserialize(in, MessagingService.VERSION_40);
            assertEquals(2, legacyRt.getTableIds().size());
            assertNotNull(legacyRt.getPartitionUpdate(meta1));
            assertNotNull(legacyRt.getPartitionUpdate(meta2));
        }

        // Execute multi-table batch through TrieMutationMessage and read both tables back.
        List<TrieMutationMessage.Entry> batch = Arrays.asList(
            new TrieMutationMessage.Entry(p1.statementId, p1.metadata.trieWriteTemplate.templateSchemaFingerprint, meta1.id.asUUID(), bytes1),
            new TrieMutationMessage.Entry(p2.statementId, p2.metadata.trieWriteTemplate.templateSchemaFingerprint, meta2.id.asUUID(), bytes2));
        executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE,
                                                    TrieMutationMessage.FLAG_HAS_CLIENT_TIMESTAMP,
                                                    ts,
                                                    0L,
                                                    null,
                                                    batch),
                            state);

        assertRows(execute("SELECT pk, v FROM " + keyspace() + '.' + t1 + " WHERE pk = 5"), row(5, 111));
        assertRows(execute("SELECT pk, w FROM " + keyspace() + '.' + t2 + " WHERE pk = 5"), row(5, "hello"));
    }

    @Test
    public void testSingleUpdateMutationReusesDecodedBytes() throws Throwable
    {
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        TableMetadata meta = currentTableMetadata();
        ColumnMetadata colV = meta.getColumn(ByteBufferUtil.bytes("v"));
        QueryState state = newTrieQueryState(true);
        ResultMessage.Prepared prep = prepareWithState("INSERT INTO " + currentTable() + " (pk, ck, v) VALUES (?, ?, ?)", state);
        assertNotNull(prep.metadata.trieWriteTemplate);

        long serverTs = ClientState.getTimestamp();
        // A placeholder timestamp as wide as the server's, the client timestamp itself, and a one-byte placeholder.
        long[] clientTs = { serverTs - 1000L, serverTs, EncodingStats.TIMESTAMP_EPOCH + 1 };
        boolean[] hasClientTs = { false, true, false };
        boolean[] reusesBytes = { true, true, false };
        for (int i = 0; i < clientTs.length; i++)
        {
            byte[] payload = serializeUpdate(buildTrieUpdate(meta, i, liveRow(colV, i, clientTs[i], i)));
            TrieMutationMessage.Entry entry = decodeEntry(prep, meta, payload);

            TriePartitionUpdateValidator.ValidatedEntry unprefixed = validate(new TrieMutationMessage.Entry(entry.statementId, entry.templateSchemaFingerprint, entry.tableId, payload),
                                                                              meta, prep, state, serverTs, hasClientTs[i]);
            Mutation reserialized = TriePartitionUpdateValidator.buildPreSerializedMutation(keyspace(), unprefixed.key, Collections.singletonList(unprefixed));
            TriePartitionUpdateValidator.ValidatedEntry validated = validate(entry, meta, prep, state, serverTs, hasClientTs[i]);
            Mutation mutation = TriePartitionUpdateValidator.buildPreSerializedMutation(keyspace(), validated.key, Collections.singletonList(validated));

            byte[] expected = serializeMutation(reserialized, MessagingService.VERSION_DS_23);
            assertArrayEquals(expected, serializeMutation(mutation, MessagingService.VERSION_DS_23));
            assertArrayEquals(serializeMutation(reserialized, MessagingService.VERSION_DS_21), serializeMutation(mutation, MessagingService.VERSION_DS_21));
            if (reusesBytes[i])
                assertArrayEquals(expected, entry.rawFramedBytes);
            else
                assertArrayEquals(payload, payload(entry));

            try (DataInputBuffer in = new DataInputBuffer(expected))
            {
                Mutation roundTripped = Mutation.serializer.deserialize(in, MessagingService.VERSION_DS_23);
                assertEquals(serverTs, roundTripped.getPartitionUpdate(meta).stats().minTimestamp);
            }
            mutation.apply();
            assertRows(execute("SELECT ck, v, WRITETIME(v) FROM %s WHERE pk = ?", i), row(i, i, serverTs));
        }

        // Revalidating a previously claimed prefixed entry must not overwrite the first mutation's cached bytes.
        byte[] reusePayload = serializeUpdate(buildTrieUpdate(meta, 99, liveRow(colV, 99, serverTs - 500L, 99)));
        TrieMutationMessage.Entry sharedEntry = decodeEntry(prep, meta, reusePayload);
        TriePartitionUpdateValidator.ValidatedEntry firstValidated = validate(sharedEntry, meta, prep, state, serverTs, false);
        Mutation firstMutation = TriePartitionUpdateValidator.buildPreSerializedMutation(keyspace(), firstValidated.key, Collections.singletonList(firstValidated));
        byte[] firstBytes = serializeMutation(firstMutation, MessagingService.VERSION_DS_23).clone();

        TriePartitionUpdateValidator.ValidatedEntry secondValidated = validate(sharedEntry, meta, prep, state, serverTs + 5000L, false);
        Mutation secondMutation = TriePartitionUpdateValidator.buildPreSerializedMutation(keyspace(), secondValidated.key, Collections.singletonList(secondValidated));
        assertArrayEquals(firstBytes, serializeMutation(firstMutation, MessagingService.VERSION_DS_23));
        byte[] secondBytes = serializeMutation(secondMutation, MessagingService.VERSION_DS_23);
        try (DataInputBuffer in = new DataInputBuffer(secondBytes))
        {
            Mutation roundTripped = Mutation.serializer.deserialize(in, MessagingService.VERSION_DS_23);
            assertEquals(serverTs + 5000L, roundTripped.getPartitionUpdate(meta).stats().minTimestamp);
        }
    }

    @Test
    public void testMultiTableMutationForOnePartitionIsReserialized() throws Throwable
    {
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        String t1 = currentTable();
        TableMetadata meta1 = currentTableMetadata();
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        String t2 = currentTable();
        TableMetadata meta2 = currentTableMetadata();
        QueryState state = newTrieQueryState(true);
        ResultMessage.Prepared p1 = prepareWithState("INSERT INTO " + t1 + " (pk, ck, v) VALUES (?, ?, ?)", state);
        ResultMessage.Prepared p2 = prepareWithState("INSERT INTO " + t2 + " (pk, ck, v) VALUES (?, ?, ?)", state);

        long ts = ClientState.getTimestamp();
        byte[] payload1 = serializeUpdate(buildTrieUpdate(meta1, 1, liveRow(meta1.getColumn(ByteBufferUtil.bytes("v")), 1, ts, 10)));
        byte[] payload2 = serializeUpdate(buildTrieUpdate(meta2, 1, liveRow(meta2.getColumn(ByteBufferUtil.bytes("v")), 2, ts, 20)));
        TrieMutationMessage.Entry e1 = decodeEntry(p1, meta1, payload1);
        TrieMutationMessage.Entry e2 = decodeEntry(p2, meta2, payload2);

        TriePartitionUpdateValidator.ValidatedEntry v1 = validate(e1, meta1, p1, state, ts, true);
        TriePartitionUpdateValidator.ValidatedEntry v2 = validate(e2, meta2, p2, state, ts, true);
        Mutation mutation = TriePartitionUpdateValidator.buildPreSerializedMutation(keyspace(), v1.key, Arrays.asList(v1, v2));
        assertArrayEquals(payload1, payload(e1));
        assertArrayEquals(payload2, payload(e2));

        try (DataInputBuffer in = new DataInputBuffer(serializeMutation(mutation, MessagingService.VERSION_DS_23)))
        {
            Mutation roundTripped = Mutation.serializer.deserialize(in, MessagingService.VERSION_DS_23);
            assertEquals(2, roundTripped.getTableIds().size());
            roundTripped.apply();
        }
        assertRows(execute("SELECT pk, ck, v FROM " + keyspace() + '.' + t1), row(1, 1, 10));
        assertRows(execute("SELECT pk, ck, v FROM " + keyspace() + '.' + t2), row(1, 2, 20));
    }

    @Test
    public void testUnpreparedOnSchemaAndDefaultTtlChange() throws Throwable
    {
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        TableMetadata beforeMeta = currentTableMetadata();
        QueryState state = newTrieQueryState(true);

        ResultMessage.Prepared prep = prepareWithState("INSERT INTO " + currentTable() + " (pk, v) VALUES (?, ?)", state);
        assertNotNull(prep.metadata.trieWriteTemplate);
        long fpInitial = prep.metadata.trieWriteTemplate.templateSchemaFingerprint;

        long ts = ClientState.getTimestamp();
        Row.Builder rb = BTreeRow.unsortedBuilder();
        rb.newRow(Clustering.EMPTY);
        rb.addPrimaryKeyLivenessInfo(LivenessInfo.create(ts, FBUtilities.nowInSeconds()));
        rb.addCell(BufferCell.live(beforeMeta.getColumn(ByteBufferUtil.bytes("v")), ts, ByteBufferUtil.bytes(1)));
        byte[] bytes = serializeUpdate(buildTrieUpdate(beforeMeta, 1, rb.build()));

        // Alter default_time_to_live -> fingerprint must change -> UNPREPARED.
        execute("ALTER TABLE %s WITH default_time_to_live = 120");
        long fpAfterTtl = TrieWriteTemplate.computeSchemaFingerprint(currentTableMetadata());
        assertNotEquals(fpInitial, fpAfterTtl);

        try
        {
            TrieMutationMessage.Entry stale = new TrieMutationMessage.Entry(prep.statementId, fpInitial, beforeMeta.id.asUUID(), bytes);
            executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE, 0, 0L, 0L, null, Collections.singletonList(stale)), state);
            fail("Stale templateSchemaFingerprint after default_time_to_live change must throw PreparedQueryNotFoundException");
        }
        catch (PreparedQueryNotFoundException expected)
        {
            // expected
        }

        // Re-prepare with default_time_to_live=120, then send non-expiring cells -> must reject.
        ResultMessage.Prepared prep2 = prepareWithState("INSERT INTO " + currentTable() + " (pk, v) VALUES (?, ?)", state);
        assertEquals(fpAfterTtl, prep2.metadata.trieWriteTemplate.templateSchemaFingerprint);
        try
        {
            TrieMutationMessage.Entry noTtl = new TrieMutationMessage.Entry(prep2.statementId, fpAfterTtl, beforeMeta.id.asUUID(), bytes);
            executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE, 0, 0L, 0L, null, Collections.singletonList(noTtl)), state);
            fail("Non-expiring cells on table with default_time_to_live > 0 must be rejected");
        }
        catch (InvalidRequestException expected)
        {
            assertTrue(expected.getMessage().contains("default_time_to_live"));
        }

        // Alter columns -> fingerprint must change again.
        execute("ALTER TABLE %s ADD extra text");
        assertNotEquals(fpAfterTtl, TrieWriteTemplate.computeSchemaFingerprint(currentTableMetadata()));
    }

    @Test
    public void testNegativeAndMalformedPayloadsRejected() throws Throwable
    {
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        createTable("CREATE TABLE %s (pk int, ck int, v1 int, v2 int, PRIMARY KEY (pk, ck))");
        TableMetadata meta = currentTableMetadata();
        ColumnMetadata colV1 = meta.getColumn(ByteBufferUtil.bytes("v1"));
        ColumnMetadata colV2 = meta.getColumn(ByteBufferUtil.bytes("v2"));
        QueryState state = newTrieQueryState(true);

        ResultMessage.Prepared prepUpdateV1 = prepareWithState("UPDATE " + currentTable() + " SET v1 = ? WHERE pk = ? AND ck = ?", state);
        assertNotNull(prepUpdateV1.metadata.trieWriteTemplate);
        long fpUpdateV1 = prepUpdateV1.metadata.trieWriteTemplate.templateSchemaFingerprint;
        long ts = ClientState.getTimestamp();

        // 1. Unnegotiated connection rejected with ProtocolException.
        Row.Builder okRow = BTreeRow.unsortedBuilder();
        okRow.newRow(Clustering.make(ByteBufferUtil.bytes(1)));
        okRow.addCell(BufferCell.live(colV1, ts, ByteBufferUtil.bytes(10)));
        byte[] okBytes = serializeUpdate(buildTrieUpdate(meta, 1, okRow.build()));
        TrieMutationMessage.Entry okEntry = new TrieMutationMessage.Entry(
            prepUpdateV1.statementId, fpUpdateV1, meta.id.asUUID(), okBytes);
        try
        {
            executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE, 0, 0L, 0L, null, Collections.singletonList(okEntry)),
                                newTrieQueryState(false));
            fail("Unnegotiated TRIE_MUTATION must throw ProtocolException");
        }
        catch (ProtocolException expected)
        {
            // expected
        }

        // 2. Template violation: writing v2 on a template that only binds v1.
        Row.Builder wrongColRow = BTreeRow.unsortedBuilder();
        wrongColRow.newRow(Clustering.make(ByteBufferUtil.bytes(1)));
        wrongColRow.addCell(BufferCell.live(colV2, ts, ByteBufferUtil.bytes(20)));
        byte[] wrongColBytes = serializeUpdate(buildTrieUpdate(meta, 1, wrongColRow.build()));
        try
        {
            TrieMutationMessage.Entry bad = new TrieMutationMessage.Entry(
                prepUpdateV1.statementId, fpUpdateV1, meta.id.asUUID(), wrongColBytes);
            executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE, 0, 0L, 0L, null, Collections.singletonList(bad)), state);
            fail("Writing unbound column v2 must be rejected");
        }
        catch (InvalidRequestException expected)
        {
            assertTrue(expected.getMessage().contains("not permitted by prepared template"));
        }

        // 3. Template violation: primary key liveness on UPDATE template.
        Row.Builder livenessRow = BTreeRow.unsortedBuilder();
        livenessRow.newRow(Clustering.make(ByteBufferUtil.bytes(1)));
        livenessRow.addPrimaryKeyLivenessInfo(LivenessInfo.create(ts, FBUtilities.nowInSeconds()));
        livenessRow.addCell(BufferCell.live(colV1, ts, ByteBufferUtil.bytes(10)));
        byte[] livenessBytes = serializeUpdate(buildTrieUpdate(meta, 1, livenessRow.build()));
        try
        {
            TrieMutationMessage.Entry bad = new TrieMutationMessage.Entry(
                prepUpdateV1.statementId, fpUpdateV1, meta.id.asUUID(), livenessBytes);
            executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE, 0, 0L, 0L, null, Collections.singletonList(bad)), state);
            fail("Primary key liveness on UPDATE template must be rejected");
        }
        catch (InvalidRequestException expected)
        {
            assertTrue(expected.getMessage().contains("INSERT"));
        }

        // 4. Duplicate (tableId, pk) in a single TRIE_MUTATION batch.
        try
        {
            executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE, 0, 0L, 0L, null, Arrays.asList(okEntry, okEntry)), state);
            fail("Duplicate (tableId, pk) must be rejected");
        }
        catch (InvalidRequestException expected)
        {
            assertTrue(expected.getMessage().contains("Duplicate"));
        }

        // 5. Malformed cell value bytes (3-byte int).
        Row.Builder badValRow = BTreeRow.unsortedBuilder();
        badValRow.newRow(Clustering.make(ByteBufferUtil.bytes(1)));
        badValRow.addCell(BufferCell.live(colV1, ts, ByteBuffer.wrap(new byte[]{ 1, 2, 3 })));
        byte[] badValBytes = serializeUpdate(buildTrieUpdate(meta, 1, badValRow.build()));
        try
        {
            TrieMutationMessage.Entry bad = new TrieMutationMessage.Entry(
                prepUpdateV1.statementId, fpUpdateV1, meta.id.asUUID(), badValBytes);
            executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE, 0, 0L, 0L, null, Collections.singletonList(bad)), state);
            fail("Invalid int cell value bytes must be rejected");
        }
        catch (InvalidRequestException expected)
        {
            assertTrue(expected.getMessage().contains("Invalid cell value"));
        }

        // 6. Disallowed live cell combined with a partition deletion under a partition-delete template.
        ResultMessage.Prepared prepPartDel = prepareWithState("DELETE FROM " + currentTable() + " WHERE pk = ?", state);
        Row.Builder liveUnderPartDel = BTreeRow.unsortedBuilder();
        liveUnderPartDel.newRow(Clustering.make(ByteBufferUtil.bytes(1)));
        liveUnderPartDel.addCell(BufferCell.live(colV1, ts + 1L, ByteBufferUtil.bytes(10)));
        byte[] shadowedBytes = serializeUpdate(buildTrieUpdate(meta, 1, DeletionTime.build(ts, FBUtilities.nowInSeconds()), liveUnderPartDel.build()));
        try
        {
            TrieMutationMessage.Entry bad = new TrieMutationMessage.Entry(
                prepPartDel.statementId, prepPartDel.metadata.trieWriteTemplate.templateSchemaFingerprint, meta.id.asUUID(), shadowedBytes);
            executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE,
                                                        TrieMutationMessage.FLAG_HAS_CLIENT_TIMESTAMP,
                                                        ts,
                                                        0L,
                                                        null,
                                                        Collections.singletonList(bad)),
                                state);
            fail("Shadowed or disallowed live cell under partition delete must be rejected");
        }
        catch (InvalidRequestException expected)
        {
            // expected
        }

        // 7. OnDiskTrieValidator structural rejections: out-of-order transitions, DAG sharing, non-root deletion branch, empty payload.
        InMemoryTrie<Byte> twoChild = InMemoryTrie.shortLived(ByteComparable.Version.OSS50);
        twoChild.putSingleton(ByteComparable.preencoded(ByteComparable.Version.OSS50, new byte[]{ 0x10 }), (byte) 1, (o, n) -> n);
        twoChild.putSingleton(ByteComparable.preencoded(ByteComparable.Version.OSS50, new byte[]{ 0x20 }), (byte) 2, (o, n) -> n);
        byte[] validTwoChild;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            OnDiskTrieWriter.write(twoChild, false, (o, b) -> o.writeByte(b), out);
            validTwoChild = out.toByteArray();
        }
        OnDiskTrieValidator.validateDeletionAwareStructure(ByteBuffer.wrap(validTwoChild), ByteComparable.Version.OSS50, 1024);

        // 7a. Out-of-order sparse transitions: swap the two transition bytes (0x20, 0x10) right before the root node code.
        byte[] outOfOrder = Arrays.copyOf(validTwoChild, validTwoChild.length);
        int t1Idx = outOfOrder.length - 3;
        int t0Idx = outOfOrder.length - 2;
        assertEquals(0x20, outOfOrder[t1Idx] & 0xFF);
        assertEquals(0x10, outOfOrder[t0Idx] & 0xFF);
        outOfOrder[t1Idx] = 0x10;
        outOfOrder[t0Idx] = 0x20;
        try
        {
            OnDiskTrieValidator.validateDeletionAwareStructure(ByteBuffer.wrap(outOfOrder), ByteComparable.Version.OSS50, 1024);
            fail("Out-of-order transitions must be rejected by OnDiskTrieValidator");
        }
        catch (IllegalArgumentException expected)
        {
            assertTrue(expected.getMessage().contains("Non-ascending"));
        }

        // 7b. DAG sharing: in a 3-child Sparse(bpp=1) node, copy child 1's delta into child 2's delta so two transitions share one node.
        InMemoryTrie<Byte> threeChild = InMemoryTrie.shortLived(ByteComparable.Version.OSS50);
        threeChild.putSingleton(ByteComparable.preencoded(ByteComparable.Version.OSS50, new byte[]{ 0x10 }), (byte) 1, (o, n) -> n);
        threeChild.putSingleton(ByteComparable.preencoded(ByteComparable.Version.OSS50, new byte[]{ 0x20 }), (byte) 2, (o, n) -> n);
        threeChild.putSingleton(ByteComparable.preencoded(ByteComparable.Version.OSS50, new byte[]{ 0x30 }), (byte) 3, (o, n) -> n);
        byte[] dagSharing;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            OnDiskTrieWriter.write(threeChild, false, (o, b) -> o.writeByte(b), out);
            dagSharing = out.toByteArray();
        }
        assertEquals(0x30, dagSharing[dagSharing.length - 4] & 0xFF);
        assertEquals(0x20, dagSharing[dagSharing.length - 3] & 0xFF);
        assertEquals(0x10, dagSharing[dagSharing.length - 2] & 0xFF);
        dagSharing[dagSharing.length - 5] = dagSharing[dagSharing.length - 6];
        try
        {
            OnDiskTrieValidator.validateDeletionAwareStructure(ByteBuffer.wrap(dagSharing), ByteComparable.Version.OSS50, 1024);
            fail("DAG node sharing must be rejected by OnDiskTrieValidator");
        }
        catch (IllegalArgumentException expected)
        {
            assertTrue(expected.getMessage().contains("DAG"));
        }

        // 7c. Non-root deletion branch: prefix a partition-deletion TriePartitionUpdate with [0x10] so the deletion branch sits at depth 1.
        TriePartitionUpdate partDelUpdate = buildTrieUpdate(meta, 1, DeletionTime.build(ts, FBUtilities.nowInSeconds()));
        DeletionAwareTrie<Object, TrieTombstoneMarker> nestedDelTrie =
            partDelUpdate.trie().prefixedBy(ByteComparable.preencoded(ByteComparable.Version.OSS50, new byte[]{ 0x10 }));
        byte[] nonRootDelBytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            OnDiskDeletionAwareTrieWriter.write(nestedDelTrie,
                                                (o, v) -> o.writeByte(1),
                                                (o, m) -> o.writeByte(2),
                                                out);
            nonRootDelBytes = out.toByteArray();
        }
        try
        {
            OnDiskTrieValidator.validateDeletionAwareStructure(ByteBuffer.wrap(nonRootDelBytes), ByteComparable.Version.OSS50, 1024);
            fail("Non-root deletion branch must be rejected by OnDiskTrieValidator");
        }
        catch (IllegalArgumentException expected)
        {
            assertTrue(expected.getMessage().contains("partition root"));
        }

        // 7d. Empty payload rejected.
        try
        {
            OnDiskTrieValidator.validateDeletionAwareStructure(ByteBuffer.wrap(new byte[0]), ByteComparable.Version.OSS50, 1024);
            fail("Empty trie bytes must be rejected by OnDiskTrieValidator");
        }
        catch (IllegalArgumentException expected)
        {
            // expected
        }

        // 8. Truncated/oversized header length must throw InvalidRequestException without large allocation.
        byte[] badLenHeader;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeUnsignedVInt32(Integer.MAX_VALUE - 16);
            out.writeByte(0);
            badLenHeader = out.toByteArray();
        }
        try
        {
            TrieMutationMessage.Entry bad = new TrieMutationMessage.Entry(prepUpdateV1.statementId, fpUpdateV1, meta.id.asUUID(), badLenHeader);
            executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE, 0, 0L, 0L, null, Collections.singletonList(bad)), state);
            fail("Oversized partition key length must throw InvalidRequestException");
        }
        catch (InvalidRequestException expected)
        {
            // expected
        }

        // 8b. Oversized column-name length inside SerializationHeader must throw InvalidRequestException without large allocation.
        byte[] badColNameHeader;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ByteBufferUtil.writeWithVIntLength(ByteBufferUtil.bytes(1), out); // pk
            out.writeByte(0); // flags
            out.writeUnsignedVInt32(1); // rows
            out.writeUnsignedVInt32(0); // tombstones
            out.writeUnsignedVInt32(1); // dataSize
            // EncodingStats.NO_STATS: 0, 0, 0
            out.writeUnsignedVInt(0L);
            out.writeUnsignedVInt(0L);
            out.writeUnsignedVInt(0L);
            out.writeUnsignedVInt(0L); // static cols = 0
            out.writeUnsignedVInt(1L); // regular cols = 1
            out.writeUnsignedVInt32(Integer.MAX_VALUE - 16); // oversized column name length
            out.writeByte(0);
            badColNameHeader = out.toByteArray();
        }
        try
        {
            TrieMutationMessage.Entry bad = new TrieMutationMessage.Entry(prepUpdateV1.statementId, fpUpdateV1, meta.id.asUUID(), badColNameHeader);
            executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE, 0, 0L, 0L, null, Collections.singletonList(bad)), state);
            fail("Oversized column name length must throw InvalidRequestException");
        }
        catch (InvalidRequestException expected)
        {
            // expected
        }

        // 9. Multi-row regular entry rejected on single prepared template.
        Row.Builder r1 = BTreeRow.unsortedBuilder();
        r1.newRow(Clustering.make(ByteBufferUtil.bytes(1)));
        r1.addCell(BufferCell.live(colV1, ts, ByteBufferUtil.bytes(10)));
        Row.Builder r2 = BTreeRow.unsortedBuilder();
        r2.newRow(Clustering.make(ByteBufferUtil.bytes(2)));
        r2.addCell(BufferCell.live(colV1, ts, ByteBufferUtil.bytes(20)));
        byte[] twoRowsBytes = serializeUpdate(buildTrieUpdate(meta, 1, r1.build(), r2.build()));
        try
        {
            TrieMutationMessage.Entry bad = new TrieMutationMessage.Entry(prepUpdateV1.statementId, fpUpdateV1, meta.id.asUUID(), twoRowsBytes);
            executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE, 0, 0L, 0L, null, Collections.singletonList(bad)), state);
            fail("Multiple regular rows in a single TRIE_MUTATION entry must be rejected");
        }
        catch (InvalidRequestException expected)
        {
            assertTrue(expected.getMessage().contains("Multiple regular rows"));
        }

        // 10. Guardrails (user_timestamps_enabled, logged_batch_enabled) and QueryEvents audit notification.
        boolean prevUserTs = Guardrails.instance.getUserTimestampsEnabled();
        boolean prevLoggedBatch = Guardrails.instance.getLoggedBatchEnabled();
        AtomicInteger executeSuccessEvents = new AtomicInteger();
        QueryEvents.Listener auditListener = new QueryEvents.Listener()
        {
            @Override
            public void executeSuccess(CQLStatement statement, String query, QueryOptions options, QueryState qs, long queryTime, Message.Response response)
            {
                executeSuccessEvents.incrementAndGet();
            }
        };
        QueryEvents.instance.registerListener(auditListener);
        try
        {
            Guardrails.instance.setUserTimestampsEnabled(false);
            try
            {
                executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE,
                                                            TrieMutationMessage.FLAG_HAS_CLIENT_TIMESTAMP,
                                                            ts,
                                                            0L,
                                                            null,
                                                            Collections.singletonList(okEntry)),
                                    state);
                fail("Client timestamp must be rejected when user_timestamps_enabled is false");
            }
            catch (GuardrailViolatedException expected)
            {
                // expected
            }
            Guardrails.instance.setUserTimestampsEnabled(true);

            Guardrails.instance.setLoggedBatchEnabled(false);
            try
            {
                executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE,
                                                            TrieMutationMessage.FLAG_LOGGED_BATCH,
                                                            0L,
                                                            0L,
                                                            null,
                                                            Collections.singletonList(okEntry)),
                                    state);
                fail("Logged batch must be rejected when logged_batch_enabled is false");
            }
            catch (GuardrailViolatedException expected)
            {
                // expected
            }
            Guardrails.instance.setLoggedBatchEnabled(true);

            // Successful TRIE_MUTATION emits QueryEvents.executeSuccess for audit/FQL.
            executeTrieMutation(new TrieMutationMessage(ConsistencyLevel.ONE, 0, 0L, 0L, null, Collections.singletonList(okEntry)), state);
            assertEquals("QueryEvents.executeSuccess must fire for TRIE_MUTATION", 1, executeSuccessEvents.get());
        }
        finally
        {
            QueryEvents.instance.unregisterListener(auditListener);
            Guardrails.instance.setUserTimestampsEnabled(prevUserTs);
            Guardrails.instance.setLoggedBatchEnabled(prevLoggedBatch);
        }
    }

    @Test
    public void testStaticCollectionDeletionOnlyPreservesStaticRowAndBTreeRoundTrip() throws Throwable
    {
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        createTable("CREATE TABLE %s (pk int, ck int, sm map<text, int> static, v1 int, v2 text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        TableMetadata meta = currentTableMetadata();
        QueryState state = newTrieQueryState(true);
        String fqTable = keyspace() + '.' + currentTable();

        // 1. Deletion-only static complex column: no live static cells, deletion lives solely in deletion branch.
        ResultMessage.Prepared prepDelStatic = prepareWithState("DELETE sm FROM " + fqTable + " WHERE pk = ?", state);
        TrieWriteTemplate delTpl = prepDelStatic.metadata.trieWriteTemplate;
        assertNotNull(delTpl);

        long ts = FBUtilities.timestampMicros();
        long nowInSec = FBUtilities.nowInSeconds();
        ColumnMetadata colSm = meta.getColumn(ByteBufferUtil.bytes("sm"));
        DeletionTime delTime = DeletionTime.build(ts, nowInSec);
        Row.Builder srb = BTreeRow.unsortedBuilder();
        srb.newRow(Clustering.STATIC_CLUSTERING);
        srb.addComplexDeletion(colSm, delTime);
        TriePartitionUpdate expectedStaticDel = buildTrieUpdate(meta, 1, srb.build());
        byte[] staticDelBytes = serializeUpdate(expectedStaticDel);

        TriePartitionUpdateValidator.ValidatedEntry validatedDel =
            TriePartitionUpdateValidator.validateAndRelocate(staticDelBytes,
                                                             0,
                                                             staticDelBytes.length,
                                                             false,
                                                             meta,
                                                             delTpl,
                                                             state.getClientState(),
                                                             ts,
                                                             nowInSec,
                                                             true,
                                                             true);
        Mutation delMutation = TriePartitionUpdateValidator.buildPreSerializedMutation(meta.keyspace, validatedDel.key, validatedDel);
        PartitionUpdate validatedDelUpdate = delMutation.getPartitionUpdate(meta);
        assertEquals(delTime, validatedDelUpdate.staticRow().getComplexColumnData(colSm).complexDeletion());

        // BTree wire round-trip (used when sending mutations to peers below VERSION_DS_21) must preserve the static deletion.
        byte[] btreeWire;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            PartitionUpdate.serializer.serialize(validatedDelUpdate, out, MessagingService.VERSION_40);
            btreeWire = out.toByteArray();
        }
        try (DataInputBuffer in = new DataInputBuffer(btreeWire))
        {
            PartitionUpdate roundTripped = PartitionUpdate.serializer.deserialize(in,
                                                                                MessagingService.VERSION_40,
                                                                                DeserializationHelper.Flag.FROM_REMOTE);
            assertNotNull(roundTripped.staticRow().getComplexColumnData(colSm));
            assertEquals(delTime, roundTripped.staticRow().getComplexColumnData(colSm).complexDeletion());
        }
    }

    @Test
    public void testValidatedSimpleUpdateAffectedColumnCountParity() throws Throwable
    {
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        createTable("CREATE TABLE %s (pk int, ck int, v1 int, v2 text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        TableMetadata meta = currentTableMetadata();
        QueryState state = newTrieQueryState(true);
        String fqTable = keyspace() + '.' + currentTable();

        ResultMessage.Prepared prepIns = prepareWithState("INSERT INTO " + fqTable + " (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", state);
        TrieWriteTemplate insTpl = prepIns.metadata.trieWriteTemplate;
        assertNotNull(insTpl);

        long ts = FBUtilities.timestampMicros();
        long nowInSec = FBUtilities.nowInSeconds();
        ColumnMetadata colV1 = meta.getColumn(ByteBufferUtil.bytes("v1"));
        ColumnMetadata colV2 = meta.getColumn(ByteBufferUtil.bytes("v2"));
        Row.Builder rb = BTreeRow.unsortedBuilder();
        rb.newRow(Clustering.make(ByteBufferUtil.bytes(7)));
        rb.addPrimaryKeyLivenessInfo(LivenessInfo.create(ts, nowInSec));
        rb.addCell(BufferCell.live(colV1, ts, ByteBufferUtil.bytes(123)));
        rb.addCell(BufferCell.live(colV2, ts, ByteBufferUtil.bytes("hello")));
        TriePartitionUpdate expectedIns = buildTrieUpdate(meta, 5, rb.build());
        byte[] rawInsBytes = serializeUpdate(expectedIns);

        TriePartitionUpdateValidator.ValidatedEntry validatedIns =
            TriePartitionUpdateValidator.validateAndRelocate(rawInsBytes,
                                                             0,
                                                             rawInsBytes.length,
                                                             false,
                                                             meta,
                                                             insTpl,
                                                             state.getClientState(),
                                                             ts,
                                                             nowInSec,
                                                             true,
                                                             false);
        PartitionUpdate validatedInsUpdate = TriePartitionUpdateValidator.buildPreSerializedMutation(meta.keyspace, validatedIns.key, validatedIns)
                                                                         .getPartitionUpdate(meta);
        assertEquals(expectedIns.affectedColumnCount(), validatedInsUpdate.affectedColumnCount());
        assertEquals(2, validatedInsUpdate.affectedColumnCount());
    }
}
