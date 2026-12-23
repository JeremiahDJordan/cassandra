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

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntPredicate;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.embedded.EmbeddedChannel;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.EncodedRows;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadSizeAbortException;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.QueryInfoTrackerTest;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.trie.RefCountedTrieBuffer;
import org.apache.cassandra.transport.Connection;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.transport.ProtocolException;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.MD5Digest;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.memory.BufferPools;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TrieNativeProtocolReadTest extends CQLTester
{
    private boolean prevTrieReadPath;
    private boolean prevTrieNativeProtocol;
    private DataStorageSpec.LongBytesBound prevCoordWarn;
    private DataStorageSpec.LongBytesBound prevCoordFail;
    private final List<Message.Response> responsesToRelease = new ArrayList<>();

    @BeforeClass
    public static void setupNetwork()
    {
        requireNetwork();
    }

    @Before
    public void saveFlags()
    {
        prevTrieReadPath = DatabaseDescriptor.isTrieReadPathEnabled();
        prevTrieNativeProtocol = DatabaseDescriptor.isTrieNativeProtocolEnabled();
        prevCoordWarn = DatabaseDescriptor.getCoordinatorReadSizeWarnThreshold();
        prevCoordFail = DatabaseDescriptor.getCoordinatorReadSizeFailThreshold();
    }

    @After
    public void restoreFlags()
    {
        releaseTrackedResponses();
        DatabaseDescriptor.setTrieReadPathEnabled(prevTrieReadPath);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(prevTrieNativeProtocol);
        DatabaseDescriptor.setCoordinatorReadSizeWarnThreshold(prevCoordWarn);
        DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(prevCoordFail);
    }

    private void releaseTrackedResponses()
    {
        for (int i = 0; i < responsesToRelease.size(); i++)
            responsesToRelease.get(i).release();
        responsesToRelease.clear();
    }

    @Test
    public void testOptionsAdvertisementAndStartupNegotiation()
    {
        DatabaseDescriptor.setTrieNativeProtocolEnabled(false);
        SupportedMessage offSupported = (SupportedMessage) new OptionsMessage()
            .execute(QueryState.forInternalCalls(), Dispatcher.RequestTime.forImmediateExecution())
            .syncUninterruptibly().getNow();
        assertFalse("TRIE_FORMAT must not be advertised when disabled",
                    offSupported.supported.containsKey(StartupMessage.TRIE_FORMAT));

        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        SupportedMessage onSupported = (SupportedMessage) new OptionsMessage()
            .execute(QueryState.forInternalCalls(), Dispatcher.RequestTime.forImmediateExecution())
            .syncUninterruptibly().getNow();
        assertEquals(Collections.singletonList("1"), onSupported.supported.get(StartupMessage.TRIE_FORMAT));
        assertEquals(0x40, ResultMessage.Kind.TRIE_ROWS.id);

        // StartupMessage V5 negotiation when enabled vs disabled vs bad version vs V4 rejection.
        Connection.Tracker noopTracker = new Connection.Tracker()
        {
            @Override
            public void addConnection(Channel ch, Connection connection)
            {
            }

            @Override
            public boolean isRunning()
            {
                return true;
            }
        };
        Map<String, String> startupOpts = new HashMap<>();
        startupOpts.put(StartupMessage.CQL_VERSION, "3.0.0");
        startupOpts.put(StartupMessage.TRIE_FORMAT, "1");

        ClientState csOff = ClientState.forExternalCalls(new InetSocketAddress("127.0.0.1", 9042));
        DatabaseDescriptor.setTrieNativeProtocolEnabled(false);
        StartupMessage startupOff = new StartupMessage(startupOpts);
        startupOff.attach(new Connection(new EmbeddedChannel(), ProtocolVersion.V5, noopTracker));
        startupOff.execute(new QueryState(csOff), Dispatcher.RequestTime.forImmediateExecution()).syncUninterruptibly().getNow();
        assertFalse("TRIE_FORMAT must be ignored when feature flag is off", csOff.isTrieFormatEnabled());

        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        ClientState csOn = ClientState.forExternalCalls(new InetSocketAddress("127.0.0.1", 9042));
        StartupMessage startupOn = new StartupMessage(startupOpts);
        startupOn.attach(new Connection(new EmbeddedChannel(), ProtocolVersion.V5, noopTracker));
        startupOn.execute(new QueryState(csOn), Dispatcher.RequestTime.forImmediateExecution()).syncUninterruptibly().getNow();
        assertTrue("TRIE_FORMAT=1 must negotiate on enabled server", csOn.isTrieFormatEnabled());
        assertTrue(csOn.cloneWithKeyspaceIfSet(KEYSPACE).isTrieFormatEnabled());

        startupOpts.put(StartupMessage.TRIE_FORMAT, "2");
        ClientState csV2 = ClientState.forExternalCalls(new InetSocketAddress("127.0.0.1", 9042));
        StartupMessage startupV2 = new StartupMessage(startupOpts);
        startupV2.attach(new Connection(new EmbeddedChannel(), ProtocolVersion.V5, noopTracker));
        try
        {
            startupV2.execute(new QueryState(csV2), Dispatcher.RequestTime.forImmediateExecution()).syncUninterruptibly().getNow();
            fail("TRIE_FORMAT=2 must be rejected now that version 1 includes rowOrder");
        }
        catch (ProtocolException expected)
        {
            // expected
        }
        startupOpts.put(StartupMessage.TRIE_FORMAT, "1");

        ClientState csV4 = ClientState.forExternalCalls(new InetSocketAddress("127.0.0.1", 9042));
        StartupMessage startupV4 = new StartupMessage(startupOpts);
        startupV4.attach(new Connection(new EmbeddedChannel(), ProtocolVersion.V4, noopTracker));
        try
        {
            startupV4.execute(new QueryState(csV4), Dispatcher.RequestTime.forImmediateExecution()).syncUninterruptibly().getNow();
            fail("TRIE_FORMAT on V4 must throw ProtocolException");
        }
        catch (ProtocolException expected)
        {
            // expected
        }

        Map<String, String> badOpts = new HashMap<>();
        badOpts.put(StartupMessage.CQL_VERSION, "3.0.0");
        badOpts.put(StartupMessage.TRIE_FORMAT, "99");
        ClientState csBad = ClientState.forExternalCalls(new InetSocketAddress("127.0.0.1", 9042));
        StartupMessage startupBad = new StartupMessage(badOpts);
        startupBad.attach(new Connection(new EmbeddedChannel(), ProtocolVersion.V5, noopTracker));
        try
        {
            startupBad.execute(new QueryState(csBad), Dispatcher.RequestTime.forImmediateExecution()).syncUninterruptibly().getNow();
            fail("Unsupported TRIE_FORMAT version must throw ProtocolException");
        }
        catch (ProtocolException expected)
        {
            // expected
        }
    }

    @Test
    public void testTrieLayoutDescriptorAndTrieRowsCodecRoundTrip()
    {
        createTable("CREATE TABLE %s (pk1 int, pk2 text, ck1 int, ck2 text, s text static, v int, m map<text, int>, l list<int>, st set<text>, PRIMARY KEY ((pk1, pk2), ck1, ck2)) WITH CLUSTERING ORDER BY (ck1 ASC, ck2 DESC)");
        TableMetadata meta = currentTableMetadata();

        TrieLayoutDescriptor layout = new TrieLayoutDescriptor(
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            Arrays.asList(Int32Type.instance, UTF8Type.instance),
            Arrays.asList(new TrieLayoutDescriptor.ClusteringComponent(Int32Type.instance, false),
                          new TrieLayoutDescriptor.ClusteringComponent(UTF8Type.instance, true)),
            Arrays.asList(
                new TrieLayoutDescriptor.ProjectionSlot(TrieLayoutDescriptor.SOURCE_PK_COMP, 0, TrieLayoutDescriptor.COMPLEX_NONE, null),
                new TrieLayoutDescriptor.ProjectionSlot(TrieLayoutDescriptor.SOURCE_CK_COMP, 1, TrieLayoutDescriptor.COMPLEX_NONE, null),
                new TrieLayoutDescriptor.ProjectionSlot(TrieLayoutDescriptor.SOURCE_STATIC_SIMPLE, -1, TrieLayoutDescriptor.COMPLEX_NONE, null),
                new TrieLayoutDescriptor.ProjectionSlot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1, TrieLayoutDescriptor.COMPLEX_NONE, null),
                new TrieLayoutDescriptor.ProjectionSlot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1, TrieLayoutDescriptor.COMPLEX_NONE, null),
                new TrieLayoutDescriptor.ProjectionSlot(TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX, -1, TrieLayoutDescriptor.COMPLEX_MAP, UTF8Type.instance),
                new TrieLayoutDescriptor.ProjectionSlot(TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX, -1, TrieLayoutDescriptor.COMPLEX_LIST, TimeUUIDType.instance),
                new TrieLayoutDescriptor.ProjectionSlot(TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX, -1, TrieLayoutDescriptor.COMPLEX_SET, UTF8Type.instance)));

        ByteBuf layoutBuf = Unpooled.buffer();
        try
        {
            int expectedSize = TrieLayoutDescriptor.codec.encodedSize(layout, ProtocolVersion.V5);
            TrieLayoutDescriptor.codec.encode(layout, layoutBuf, ProtocolVersion.V5);
            assertEquals(expectedSize, layoutBuf.readableBytes());
            TrieLayoutDescriptor decoded = TrieLayoutDescriptor.codec.decode(layoutBuf, ProtocolVersion.V5);
            assertEquals(0, layoutBuf.readableBytes());
            assertEquals(layout, decoded);
            assertTrue(MapType.getInstance(UTF8Type.instance, Int32Type.instance, true).isMultiCell());
            assertTrue(ListType.getInstance(Int32Type.instance, true).isMultiCell());
            assertTrue(SetType.getInstance(UTF8Type.instance, true).isMultiCell());
        }
        finally
        {
            layoutBuf.release();
        }

        ResultMessage.TrieRows.Segment seg1 = ResultMessage.TrieRows.Segment.builder()
            .flags((byte) (ResultMessage.TrieRows.SEGMENT_FLAG_SINGLE_PARTITION
                           | ResultMessage.TrieRows.SEGMENT_FLAG_HAS_STATIC_ROW
                           | ResultMessage.TrieRows.SEGMENT_FLAG_HAS_COLUMN_REMAP))
            .rowCount(3)
            .singlePartitionKey(ByteBufferUtil.bytes(42))
            .staticColumnMap(new int[]{ 0 }, new int[]{ 2 })
            .regularColumnMap(new int[]{ 0, 2 }, new int[]{ 3, 5 })
            .liveTrie(new byte[]{ 1, 2, 3, 4, 5 })
            .build();
        ResultMessage.TrieRows.Segment seg2 = ResultMessage.TrieRows.Segment.builder()
            .flags(ResultMessage.TrieRows.SEGMENT_FLAG_REVERSED)
            .rowCount(2)
            .liveTrie(new byte[]{ 9, 8, 7 })
            .build();

        ResultSet.ResultMetadata rsMeta = new ResultSet.ResultMetadata(Arrays.asList(
            meta.partitionKeyColumns().get(0),
            meta.clusteringColumns().get(1),
            meta.staticColumns().iterator().next()));
        ResultMessage.TrieRows msg = new ResultMessage.TrieRows(rsMeta, layout, Arrays.asList(seg1, seg2));
        assertEquals(5, msg.totalRowCount());

        ByteBuf msgBuf = Unpooled.buffer();
        try
        {
            int expectedSize = ResultMessage.codec.encodedSize(msg, ProtocolVersion.V5);
            ResultMessage.codec.encode(msg, msgBuf, ProtocolVersion.V5);
            assertEquals(expectedSize, msgBuf.readableBytes());

            ResultMessage<?> decodedMsg = ResultMessage.codec.decode(msgBuf, ProtocolVersion.V5);
            assertEquals(0, msgBuf.readableBytes());
            assertTrue(decodedMsg instanceof ResultMessage.TrieRows);
            ResultMessage.TrieRows decoded = (ResultMessage.TrieRows) decodedMsg;
            assertEquals(5, decoded.totalRowCount());
            assertEquals(layout, decoded.layout);
            assertEquals(2, decoded.segments.size());

            ResultMessage.TrieRows.Segment d1 = decoded.segments.get(0);
            assertTrue(d1.isSinglePartition());
            assertTrue(d1.hasStaticRow());
            assertTrue(d1.hasColumnRemap());
            assertFalse(d1.isReversed());
            assertEquals(3, d1.segmentRowCount);
            assertEquals(ByteBufferUtil.bytes(42), d1.singlePartitionKey);
            assertArrayEquals(new int[]{ 0 }, d1.staticTrieColIds);
            assertArrayEquals(new int[]{ 2 }, d1.staticResultSlots);
            assertArrayEquals(new int[]{ 0, 2 }, d1.regularTrieColIds);
            assertArrayEquals(new int[]{ 3, 5 }, d1.regularResultSlots);
            assertEquals(5L, d1.liveTrieRootPos());
            assertArrayEquals(new byte[]{ 1, 2, 3, 4, 5 }, d1.liveTrieBytesCopy());

            ResultMessage.TrieRows.Segment d2 = decoded.segments.get(1);
            assertFalse(d2.isSinglePartition());
            assertFalse(d2.hasColumnRemap());
            assertTrue(d2.isReversed());
            assertNull(d2.singlePartitionKey);
            assertEquals(3L, d2.liveTrieRootPos());
            assertArrayEquals(new byte[]{ 9, 8, 7 }, d2.liveTrieBytesCopy());
        }
        finally
        {
            msgBuf.release();
        }

        // SKIP_METADATA (Flag.NO_METADATA) must omit TrieLayoutDescriptor on the wire as well.
        ResultSet.ResultMetadata skipMeta = rsMeta.copy();
        skipMeta.setSkipMetadata();
        ResultMessage.TrieRows skipMsg = new ResultMessage.TrieRows(skipMeta, layout, Collections.singletonList(seg2));
        ByteBuf skipBuf = Unpooled.buffer();
        try
        {
            int expectedSkipSize = ResultMessage.codec.encodedSize(skipMsg, ProtocolVersion.V5);
            ResultMessage.codec.encode(skipMsg, skipBuf, ProtocolVersion.V5);
            assertEquals(expectedSkipSize, skipBuf.readableBytes());
            ResultMessage.TrieRows decodedSkip = (ResultMessage.TrieRows) ResultMessage.codec.decode(skipBuf, ProtocolVersion.V5);
            assertEquals(0, skipBuf.readableBytes());
            assertNull("Layout descriptor must be omitted when NO_METADATA is set", decodedSkip.layout);
            assertEquals(1, decodedSkip.segments.size());
        }
        finally
        {
            skipBuf.release();
        }

        // Truncated trie payload must throw ProtocolException.
        ByteBuf truncated = Unpooled.buffer();
        try
        {
            ResultMessage.codec.encode(msg, truncated, ProtocolVersion.V5);
            truncated.writerIndex(truncated.writerIndex() - 2);
            try
            {
                ResultMessage.codec.decode(truncated, ProtocolVersion.V5);
                fail("Expected ProtocolException on truncated TRIE_ROWS payload");
            }
            catch (ProtocolException expected)
            {
                // expected
            }
        }
        finally
        {
            truncated.release();
        }
    }

    @Test
    public void testEndToEndSelectTrieRowsPagingMultiSegmentAndFallbacks() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v int, m map<text, int>, PRIMARY KEY (pk, ck))");
        for (int pk = 1; pk <= 3; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, "static_" + pk);
            for (int ck = 1; ck <= 5; ck++)
            {
                Map<String, Integer> map = new HashMap<>();
                map.put("k" + ck, pk * 100 + ck);
                execute("INSERT INTO %s (pk, ck, v, m) VALUES (?, ?, ?, ?)", pk, ck, pk * 10 + ck, map);
            }
        }

        DatabaseDescriptor.setTrieReadPathEnabled(true);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);

        long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
        QueryState trieState = trieQueryState();
        QueryState legacyState = legacyQueryState();

        // 1. Unnegotiated connection stays on ResultMessage.Rows.
        ResultMessage<?> legacyRes = executeCql(legacyState, formatQuery("SELECT pk, ck, s, v, m FROM %s WHERE pk = 1"), PageSize.NONE, null);
        assertTrue("Unnegotiated client must receive ResultMessage.Rows", legacyRes instanceof ResultMessage.Rows);
        assertEquals(5, ((ResultMessage.Rows) legacyRes).result.size());

        // 2. Negotiated TRIE_FORMAT=1 returns ResultMessage.TrieRows for point, slice, reversed, duplicate & aliased projection.
        ResultMessage<?> trieRes = executeCql(trieState, formatQuery("SELECT pk, ck, s, v AS v1, v AS v2, m FROM %s WHERE pk = 1"), PageSize.NONE, null);
        assertTrue("Negotiated client must receive ResultMessage.TrieRows", trieRes instanceof ResultMessage.TrieRows);
        ResultMessage.TrieRows trieRows = (ResultMessage.TrieRows) trieRes;
        assertEquals(5, trieRows.totalRowCount());
        assertTrue("Duplicate/reordered projection must carry explicit column remap", trieRows.segments.get(0).hasColumnRemap());

        ResultMessage<?> identityRes = executeCql(trieState, formatQuery("SELECT pk, ck, s, v, m FROM %s WHERE pk = 1"), PageSize.NONE, null);
        assertTrue(identityRes instanceof ResultMessage.TrieRows);
        assertFalse("Simple-before-complex identity projection must omit column remap", ((ResultMessage.TrieRows) identityRes).segments.get(0).hasColumnRemap());
        assertEquals(1, trieRows.segments.size());
        assertTrue(trieRows.segments.get(0).isSinglePartition());
        assertTrue(trieRows.segments.get(0).hasStaticRow());
        assertEquals(6, trieRows.layout.projectionSlots.size());

        // Ad-hoc QueryMessage SKIP_METADATA must not strip TrieLayoutDescriptor since no layout is cached.
        QueryOptions skipMetaOpts = QueryOptions.create(ConsistencyLevel.ONE,
                                                        Collections.emptyList(),
                                                        true,
                                                        PageSize.NONE,
                                                        null,
                                                        null,
                                                        ProtocolVersion.V5,
                                                        null);
        Message.Response qmResp = new QueryMessage(formatQuery("SELECT pk, ck, v FROM %s WHERE pk = 1"), skipMetaOpts)
                                  .execute(trieState, Dispatcher.RequestTime.forImmediateExecution())
                                  .syncUninterruptibly().getNow();
        responsesToRelease.add(qmResp);
        assertTrue(qmResp instanceof ResultMessage.TrieRows);
        assertFalse(((ResultMessage.TrieRows) qmResp).metadata.getFlags().contains(ResultSet.Flag.NO_METADATA));

        // SERIAL consistency must fall back cleanly to Paxos ResultMessage.Rows (never TrieRows).
        ResultMessage<?> serialRes = executeCql(trieState, formatQuery("SELECT pk, ck, v FROM %s WHERE pk = 1"),
                                                ConsistencyLevel.SERIAL, PageSize.NONE, null);
        assertTrue("SERIAL read must fall back to ResultMessage.Rows", serialRes instanceof ResultMessage.Rows);
        assertEquals(5, ((ResultMessage.Rows) serialRes).result.size());

        // Static-only partition + dropped column parity between TRIE_ROWS and ROWS.
        execute("INSERT INTO %s (pk, s) VALUES (99, 'only_static')");
        ResultMessage<?> staticOnlyLegacy = executeCql(legacyState, formatQuery("SELECT pk, ck, s, v FROM %s WHERE pk = 99"), PageSize.NONE, null);
        ResultMessage<?> staticOnlyTrie = executeCql(trieState, formatQuery("SELECT pk, ck, s, v FROM %s WHERE pk = 99"), PageSize.NONE, null);
        assertTrue(staticOnlyTrie instanceof ResultMessage.TrieRows);
        assertEquals(((ResultMessage.Rows) staticOnlyLegacy).result.size(), ((ResultMessage.TrieRows) staticOnlyTrie).totalRowCount());
        assertTrue(((ResultMessage.TrieRows) staticOnlyTrie).segments.get(0).hasStaticRow());

        // Partition with NO static cells must NOT set SEGMENT_FLAG_HAS_STATIC_ROW.
        execute("INSERT INTO %s (pk, ck, v) VALUES (100, 1, 555)");
        ResultMessage<?> noStaticTrie = executeCql(trieState, formatQuery("SELECT pk, ck, s, v FROM %s WHERE pk = 100"), PageSize.NONE, null);
        assertTrue(noStaticTrie instanceof ResultMessage.TrieRows);
        assertFalse(((ResultMessage.TrieRows) noStaticTrie).segments.get(0).hasStaticRow());

        // Single-partition paging with PER PARTITION LIMIT must honor per-partition limit across pages.
        int pplTotal = 0;
        PagingState pplPaging = null;
        int pplPages = 0;
        do
        {
            ResultMessage<?> pageRes = executeCql(trieState, formatQuery("SELECT pk, ck, v FROM %s WHERE pk = 1 PER PARTITION LIMIT 3"),
                                                  PageSize.inRows(2), pplPaging);
            assertTrue(pageRes instanceof ResultMessage.TrieRows);
            ResultMessage.TrieRows page = (ResultMessage.TrieRows) pageRes;
            pplTotal += page.totalRowCount();
            pplPages++;
            pplPaging = page.metadata.getPagingState();
            assertTrue(pplPages <= 3);
        }
        while (pplPaging != null);
        assertEquals(3, pplTotal);

        ResultMessage<?> revRes = executeCql(trieState, formatQuery("SELECT pk, ck, v FROM %s WHERE pk = 1 ORDER BY ck DESC"), PageSize.NONE, null);
        assertTrue(revRes instanceof ResultMessage.TrieRows);
        ResultMessage.TrieRows revRows = (ResultMessage.TrieRows) revRes;
        assertEquals(5, revRows.totalRowCount());
        assertTrue(revRows.segments.get(0).isReversed());

        // 3. Paging across a single partition returns all 5 rows over 3 pages (2 + 2 + 1) and terminates cleanly.
        int pagedTotal = 0;
        int pages = 0;
        PagingState pagingState = null;
        do
        {
            ResultMessage<?> pageRes = executeCql(trieState, formatQuery("SELECT pk, ck, v FROM %s WHERE pk = 2"), PageSize.inRows(2), pagingState);
            assertTrue(pageRes instanceof ResultMessage.TrieRows);
            ResultMessage.TrieRows page = (ResultMessage.TrieRows) pageRes;
            pagedTotal += page.totalRowCount();
            pages++;
            pagingState = page.metadata.getPagingState();
            assertTrue("Paging loop must terminate", pages <= 4);
        }
        while (pagingState != null);
        assertEquals(5, pagedTotal);
        assertTrue(pages >= 3);

        // 4. Multi-partition IN query without post-query ordering passes through multiple segments directly.
        ResultMessage<?> inRes = executeCql(trieState, formatQuery("SELECT pk, ck, v FROM %s WHERE pk IN (1, 3) AND ck <= 2"), PageSize.NONE, null);
        assertTrue(inRes instanceof ResultMessage.TrieRows);
        ResultMessage.TrieRows inRows = (ResultMessage.TrieRows) inRes;
        assertEquals(4, inRows.totalRowCount());
        assertEquals(2, inRows.segments.size());

        // 5. Full-table range scan returns all 17 rows (15 + pk=99 static-only + pk=100 single row) as ResultMessage.TrieRows.
        ResultMessage<?> rangeRes = executeCql(trieState, formatQuery("SELECT pk, ck, v FROM %s"), PageSize.NONE, null);
        assertTrue(rangeRes instanceof ResultMessage.TrieRows);
        assertEquals(17, ((ResultMessage.TrieRows) rangeRes).totalRowCount());

        // 6. Ineligible queries fall back cleanly to ResultMessage.Rows: SELECT JSON, COUNT(*), IN ORDER BY, system.*, flag off.
        assertTrue(executeCql(trieState, formatQuery("SELECT JSON pk, ck, v FROM %s WHERE pk = 1"), PageSize.NONE, null) instanceof ResultMessage.Rows);
        assertTrue(executeCql(trieState, formatQuery("SELECT COUNT(*) FROM %s WHERE pk = 1"), PageSize.NONE, null) instanceof ResultMessage.Rows);
        assertTrue(executeCql(trieState, formatQuery("SELECT pk, ck, v FROM %s WHERE pk IN (1, 2) ORDER BY ck DESC"), PageSize.NONE, null) instanceof ResultMessage.Rows);
        assertTrue(executeCql(trieState, "SELECT key FROM system.local", PageSize.NONE, null) instanceof ResultMessage.Rows);

        DatabaseDescriptor.setTrieNativeProtocolEnabled(false);
        assertTrue(executeCql(trieState, formatQuery("SELECT pk, ck, v FROM %s WHERE pk = 1"), PageSize.NONE, null) instanceof ResultMessage.Rows);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);

        // 7. Coordinator read-size fail threshold aborts multi-row TRIE_ROWS response while allowing single-row response.
        DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(16));
        try
        {
            executeCql(trieState, formatQuery("SELECT pk, ck, s, v, m FROM %s WHERE pk = 1"), PageSize.NONE, null);
            fail("Expected ReadSizeAbortException when exceeding coordinator_read_size_fail_threshold");
        }
        catch (ReadSizeAbortException expected)
        {
            // expected
        }
        ResultMessage<?> singleRowOk = executeCql(trieState, formatQuery("SELECT pk, ck, s, v, m FROM %s WHERE pk = 1 AND ck = 1"), PageSize.NONE, null);
        assertTrue("Single-row response must still succeed above threshold", singleRowOk instanceof ResultMessage.TrieRows);
        releaseTrackedResponses();
        assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
    }

    @Test
    public void testPagesOfSingleRowPartitions() throws Throwable
    {
        SSTableFormat<?, ?> prevFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get(TrieTableFormat.NAME));
        DatabaseDescriptor.setTrieReadPathEnabled(true);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        try
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH memtable = 'trie'");
            for (int k = 0; k < 5; k++)
                execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, k);
            flush();

            for (String query : new String[]{ "SELECT k, v FROM %s WHERE k IN (0, 1, 2, 3, 4)", "SELECT k, v FROM %s" })
            {
                List<Integer> pages = new ArrayList<>();
                PagingState pagingState = null;
                do
                {
                    ResultMessage.TrieRows page = (ResultMessage.TrieRows) executeCql(trieQueryState(), formatQuery(query), PageSize.inRows(2), pagingState);
                    pages.add(page.totalRowCount());
                    pagingState = page.metadata.getPagingState();
                }
                while (pagingState != null);
                assertEquals(query, Arrays.asList(2, 2, 1), pages);
            }
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(prevFormat);
        }
    }

    @Test
    public void testRowsForClientsWithoutTrieFormat() throws Throwable
    {
        String type = createType("CREATE TYPE %s (x int, y text, z int)");
        createTable("CREATE TABLE %s (p1 int, p2 text, c1 int, c2 text, s text static, sm map<int, text> static, "
                    + "a text, b int, m map<text, int>, l list<int>, t set<text>, u " + type + ", f frozen<list<int>>, "
                    + "PRIMARY KEY ((p1, p2), c1, c2)) WITH CLUSTERING ORDER BY (c1 DESC, c2 ASC)");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");
        String[] clusterings = { "", "c", "c\0", "c\0d" };
        for (int p1 = 0; p1 < 3; p1++)
        {
            execute("INSERT INTO %s (p1, p2, s, sm) VALUES (?, 'p', ?, {2: 'two', 1: 'one'})", p1, "static" + p1);
            for (int i = 0; i < p1 * 5; i++)
            {
                execute("INSERT INTO %s (p1, p2, c1, c2, a, b, m, l, t, u, f) "
                        + "VALUES (?, 'p', ?, ?, ?, ?, {'k': 1, '': 2}, [3, 1, 2], {'t', 'r'}, {x: 1, z: 3}, [4, 5])",
                        p1, i / 4, clusterings[i % 4], i % 2 == 0 ? "" : "a" + i, (i * 5) % 7);
            }
            execute("INSERT INTO %s (p1, p2, c1, c2, a) VALUES (?, 'q', 1, 'c', null)", p1);
            execute("UPDATE %s SET m['u'] = 1 WHERE p1 = ? AND p2 = 'q' AND c1 = 2 AND c2 = 'c'", p1);
        }

        String[] queries = { "SELECT * FROM %s WHERE p1 = 2 AND p2 = 'p'",
                             "SELECT * FROM %s WHERE p1 = 2 AND p2 = 'p' ORDER BY c1 ASC, c2 DESC",
                             "SELECT * FROM %s WHERE p1 = 2 AND p2 = 'p' AND c1 = 1 AND c2 = ''",
                             "SELECT * FROM %s WHERE p1 = 0 AND p2 = 'p'",
                             "SELECT * FROM %s WHERE p1 = 9 AND p2 = 'p'",
                             "SELECT * FROM %s WHERE p1 IN (0, 1, 2) AND p2 IN ('p', 'q') LIMIT 7",
                             "SELECT * FROM %s",
                             "SELECT u, a, c2, a, p2, s FROM %s",
                             "SELECT sm, m, l FROM %s WHERE p1 = 1 AND p2 = 'p' ORDER BY c1 ASC, c2 DESC LIMIT 2",
                             "SELECT a FROM %s WHERE p1 = 1 AND p2 = 'q'",
                             "SELECT a, b, t FROM %s WHERE p1 = 2 AND p2 = 'p' ORDER BY b DESC LIMIT 6" };
        beforeAndAfterFlush(() -> {
            for (String query : queries)
            {
                DatabaseDescriptor.setTrieReadPathEnabled(false);
                ResultSet expected = ((ResultMessage.Rows) executeCql(legacyQueryState(), formatQuery(query), PageSize.NONE, null)).result;
                DatabaseDescriptor.setTrieReadPathEnabled(true);
                ResultSet actual = ((ResultMessage.Rows) executeCql(legacyQueryState(), formatQuery(query), PageSize.NONE, null)).result;
                assertTrue(query, actual.rows instanceof EncodedRows);
                assertEquals(query, expected.rows, actual.rows);

                ByteBuf encoded = Unpooled.buffer();
                ResultSet.codec.encode(actual, encoded, ProtocolVersion.V4);
                assertEquals(query, encoded.readableBytes(), ResultSet.codec.encodedSize(actual, ProtocolVersion.V4));
                assertEquals(query, expected.rows, ResultSet.codec.decode(encoded, ProtocolVersion.V4).rows);
            }
        });
    }

    @Test
    public void testReadSizeThresholdsForClientsWithoutTrieFormat() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, 'a value')");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, 'a value')");
        DatabaseDescriptor.setTrieReadPathEnabled(true);

        // The size of the values of one row
        DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(15));
        assertEquals(2, ((ResultMessage.Rows) executeCql(legacyQueryState(), formatQuery("SELECT * FROM %s WHERE pk = 0"), PageSize.NONE, null)).result.size());
        DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(14));
        assertEquals(1, ((ResultMessage.Rows) executeCql(legacyQueryState(), formatQuery("SELECT * FROM %s WHERE pk = 0 LIMIT 1"), PageSize.NONE, null)).result.size());
        assertThatThrownBy(() -> executeCql(legacyQueryState(), formatQuery("SELECT * FROM %s WHERE pk = 0"), PageSize.NONE, null))
        .isInstanceOf(ReadSizeAbortException.class);
    }

    /// A client can get the pages of a query from coordinators that use different read paths.
    @Test
    public void testPagesOfBothReadPaths() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck))");
        for (int pk = 0; pk < 4; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk);
            for (int ck = 0; ck < pk; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, ck);
        }

        for (String query : new String[]{ "SELECT pk, ck, s, v FROM %s WHERE pk IN (0, 1, 2, 3)",
                                          "SELECT pk, ck, s, v FROM %s WHERE pk IN (0, 1, 2, 3) PER PARTITION LIMIT 2",
                                          "SELECT pk, ck, s, v FROM %s WHERE pk = 0",
                                          "SELECT pk, ck, s, v FROM %s WHERE pk = 3 PER PARTITION LIMIT 2" })
        {
            for (int pageSize = 1; pageSize < 5; pageSize++)
            {
                List<Integer> expected = pageSizes(query, pageSize, page -> false);
                assertEquals(query, expected, pageSizes(query, pageSize, page -> true));
                assertEquals(query, expected, pageSizes(query, pageSize, page -> page % 2 == 0));
                assertEquals(query, expected, pageSizes(query, pageSize, page -> page % 2 == 1));
            }
        }
    }

    @Test
    public void testPagingStateAfterLastRowOfPartition() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, PRIMARY KEY (pk, ck))");
        for (int pk = 0; pk < 7; pk++)
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk);
        assertSamePagingStates("SELECT * FROM %s LIMIT 100");

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        for (int pk = 0; pk < 7; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
        assertSamePagingStates("SELECT * FROM %s LIMIT 100");
    }

    @Test
    public void testRowsAreReportedToQueryTracker() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck))");
        for (int pk = 0; pk < 4; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk);
            for (int ck = 0; ck < pk; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, ck);
        }

        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        try
        {
            for (String query : new String[]{ "SELECT * FROM %s WHERE pk = 3",
                                              "SELECT * FROM %s WHERE pk = 0",
                                              "SELECT v FROM %s WHERE pk = 3 AND ck > 0",
                                              "SELECT * FROM %s WHERE pk = 3 ORDER BY ck DESC LIMIT 2",
                                              "SELECT * FROM %s WHERE pk IN (1, 2, 3) AND ck = 0",
                                              "SELECT * FROM %s",
                                              "SELECT count(*) FROM %s WHERE pk = 3" })
            {
                String expected = trackedRows(query, trieQueryState(), false);
                assertEquals(query, expected, trackedRows(query, trieQueryState(), true));
                assertEquals(query, expected, trackedRows(query, legacyQueryState(), true));
            }
        }
        finally
        {
            StorageProxy.instance.registerQueryTracker(QueryInfoTracker.NOOP);
        }
    }

    private String trackedRows(String query, QueryState state, boolean usesTriePath) throws Throwable
    {
        DatabaseDescriptor.setTrieReadPathEnabled(usesTriePath);
        QueryInfoTrackerTest.TestQueryInfoTracker tracker = new QueryInfoTrackerTest.TestQueryInfoTracker(KEYSPACE);
        StorageProxy.instance.registerQueryTracker(tracker);
        executeCql(state, formatQuery(query), PageSize.NONE, null);
        assertTrue(query, tracker.replicaPlans.get() > 0);
        return tracker.readPartitions + " partitions, " + tracker.readRows + " rows, "
               + tracker.readFilteredPartitions + " filtered partitions, " + tracker.readFilteredRows + " filtered rows";
    }

    @Test
    public void testOneWarningOfScannedTombstones() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        for (int ck = 0; ck < 5; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, null)", ck);

        int threshold = StorageService.instance.getTombstoneWarnThreshold();
        StorageService.instance.setTombstoneWarnThreshold(3);
        try
        {
            for (boolean usesTriePath : new boolean[]{ false, true })
            {
                DatabaseDescriptor.setTrieReadPathEnabled(usesTriePath);
                ClientWarn.instance.captureWarnings();
                executeCql(legacyQueryState(), formatQuery("SELECT * FROM %s WHERE pk = 0"), PageSize.NONE, null);
                assertEquals(1, ClientWarn.instance.getWarnings().size());
            }
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
            StorageService.instance.setTombstoneWarnThreshold(threshold);
        }
    }

    /// Queries with an offset return all their rows at once.
    @Test
    public void testOffsetOfZeroIsNotPaged() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, PRIMARY KEY (pk, ck))");
        for (int ck = 0; ck < 5; ck++)
            execute("INSERT INTO %s (pk, ck) VALUES (0, ?)", ck);

        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        DatabaseDescriptor.setTrieReadPathEnabled(true);
        for (QueryState state : new QueryState[]{ trieQueryState(), legacyQueryState() })
        {
            ResultMessage.Rows rows = (ResultMessage.Rows) executeCql(state, formatQuery("SELECT * FROM %s WHERE pk = 0 LIMIT 4 OFFSET 0"), PageSize.inRows(2), null);
            assertEquals(4, rows.result.size());
            assertNull(rows.result.metadata.getPagingState());
        }
    }

    private void assertSamePagingStates(String query) throws Throwable
    {
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        for (int pageSize = 1; pageSize < 7; pageSize++)
        {
            DatabaseDescriptor.setTrieReadPathEnabled(false);
            ResultMessage<?> rows = executeCql(trieQueryState(), formatQuery(query), PageSize.inRows(pageSize), null);
            DatabaseDescriptor.setTrieReadPathEnabled(true);
            ResultMessage<?> trieRows = executeCql(trieQueryState(), formatQuery(query), PageSize.inRows(pageSize), null);
            assertEquals(((ResultMessage.Rows) rows).result.metadata.getPagingState(),
                         ((ResultMessage.TrieRows) trieRows).metadata.getPagingState());
        }
    }

    private List<Integer> pageSizes(String query, int pageSize, IntPredicate usesTriePath) throws Throwable
    {
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        List<Integer> sizes = new ArrayList<>();
        PagingState pagingState = null;
        do
        {
            DatabaseDescriptor.setTrieReadPathEnabled(usesTriePath.test(sizes.size()));
            ResultMessage<?> page = executeCql(trieQueryState(), formatQuery(query), PageSize.inRows(pageSize), pagingState);
            assertEquals(usesTriePath.test(sizes.size()), page instanceof ResultMessage.TrieRows);
            if (page instanceof ResultMessage.TrieRows)
            {
                sizes.add(((ResultMessage.TrieRows) page).totalRowCount());
                pagingState = ((ResultMessage.TrieRows) page).metadata.getPagingState();
            }
            else
            {
                sizes.add(((ResultMessage.Rows) page).result.size());
                pagingState = ((ResultMessage.Rows) page).result.metadata.getPagingState();
            }
        }
        while (pagingState != null);
        return sizes;
    }

    @Test
    public void testMultiPartitionReadAbortReleasesAccumulatedSegments() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        byte[] small = new byte[64];
        byte[] large = new byte[4096];
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, ?)", ByteBuffer.wrap(small));
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 1, ?)", ByteBuffer.wrap(small));
        execute("INSERT INTO %s (pk, ck, v) VALUES (3, 1, ?)", ByteBuffer.wrap(large));
        execute("INSERT INTO %s (pk, ck, v) VALUES (3, 2, ?)", ByteBuffer.wrap(large));
        flush();

        DatabaseDescriptor.setTrieReadPathEnabled(true);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);

        QueryState trieState = trieQueryState();
        long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
        ResultMessage<?> sanity = executeCql(trieState, formatQuery("SELECT pk, ck, v FROM %s WHERE pk = 1"), PageSize.NONE, null);
        assertTrue("Expected TrieRows on negotiated connection", sanity instanceof ResultMessage.TrieRows);
        releaseTrackedResponses();
        assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());

        DataStorageSpec.LongBytesBound prevLocalFail = DatabaseDescriptor.getLocalReadSizeFailThreshold();
        DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(1024));
        try
        {
            try
            {
                executeCql(trieState, formatQuery("SELECT pk, ck, v FROM %s WHERE pk IN (1, 2, 3)"), PageSize.NONE, null);
                fail("Expected ReadSizeAbortException on third partition");
            }
            catch (ReadSizeAbortException expected)
            {
                // expected
            }
            assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
        }
        finally
        {
            DatabaseDescriptor.setLocalReadSizeFailThreshold(prevLocalFail);
        }
    }

    @Test
    public void testExecuteSkipMetadataUsesLayoutInclusiveResultMetadataId() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck ASC)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 10)");

        DatabaseDescriptor.setTrieReadPathEnabled(true);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);

        QueryState trieState = trieQueryState();
        // Omit ck from the projection so plain ResultMetadata (which hashes projected names/types only)
        // stays identical across the clustering-order change while TrieLayoutDescriptor changes.
        String cql = "SELECT pk, v FROM " + keyspace() + '.' + table + " WHERE pk = ?";
        ResultMessage.Prepared prep = (ResultMessage.Prepared) new PrepareMessage(cql, null)
                                                               .execute(trieState, Dispatcher.RequestTime.forImmediateExecution())
                                                               .syncUninterruptibly().getNow();
        MD5Digest preparedId = prep.resultMetadataId;

        QueryOptions skipOpts = QueryOptions.create(ConsistencyLevel.ONE,
                                                    Collections.singletonList(Int32Type.instance.decompose(1)),
                                                    true,
                                                    PageSize.NONE,
                                                    null,
                                                    null,
                                                    ProtocolVersion.V5,
                                                    null);

        // First EXECUTE with SKIP_METADATA + plain prepared ID must signal METADATA_CHANGED and include layout.
        Message.Response firstResp = new ExecuteMessage(prep.statementId, preparedId, skipOpts)
                                     .execute(trieState, Dispatcher.RequestTime.forImmediateExecution())
                                     .syncUninterruptibly().getNow();
        responsesToRelease.add(firstResp);
        assertTrue(firstResp instanceof ResultMessage.TrieRows);
        ResultMessage.TrieRows firstTrie = (ResultMessage.TrieRows) firstResp;
        assertTrue(firstTrie.metadata.getFlags().contains(ResultSet.Flag.METADATA_CHANGED));
        assertFalse(firstTrie.metadata.getFlags().contains(ResultSet.Flag.NO_METADATA));
        MD5Digest trieId1 = firstTrie.metadata.getResultMetadataId();
        assertFalse("TRIE_ROWS resultMetadataId must differ from plain PREPARED ID", preparedId.equals(trieId1));
        assertFalse(firstTrie.layout.clusteringComponents.get(0).reversed);

        // Second EXECUTE echoing the layout-inclusive ID with SKIP_METADATA gets NO_METADATA.
        Message.Response secondResp = new ExecuteMessage(prep.statementId, trieId1, skipOpts)
                                      .execute(trieState, Dispatcher.RequestTime.forImmediateExecution())
                                      .syncUninterruptibly().getNow();
        responsesToRelease.add(secondResp);
        assertTrue(secondResp instanceof ResultMessage.TrieRows);
        assertTrue(((ResultMessage.TrieRows) secondResp).metadata.getFlags().contains(ResultSet.Flag.NO_METADATA));

        // Recreating the table with identical projected names/types but DESC clustering must change the layout ID.
        execute("DROP TABLE " + keyspace() + '.' + table);
        execute("CREATE TABLE " + keyspace() + '.' + table + " (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        execute("INSERT INTO " + keyspace() + '.' + table + " (pk, ck, v) VALUES (1, 1, 10)");

        ResultMessage.Prepared prep2 = (ResultMessage.Prepared) new PrepareMessage(cql, null)
                                                                .execute(trieState, Dispatcher.RequestTime.forImmediateExecution())
                                                                .syncUninterruptibly().getNow();
        assertEquals("Plain PREPARED resultMetadataId is unchanged by clustering order", preparedId, prep2.resultMetadataId);

        Message.Response afterSchemaChange = new ExecuteMessage(prep2.statementId, trieId1, skipOpts)
                                             .execute(trieState, Dispatcher.RequestTime.forImmediateExecution())
                                             .syncUninterruptibly().getNow();
        responsesToRelease.add(afterSchemaChange);
        assertTrue(afterSchemaChange instanceof ResultMessage.TrieRows);
        ResultMessage.TrieRows changedTrie = (ResultMessage.TrieRows) afterSchemaChange;
        assertTrue(changedTrie.metadata.getFlags().contains(ResultSet.Flag.METADATA_CHANGED));
        assertFalse(changedTrie.metadata.getFlags().contains(ResultSet.Flag.NO_METADATA));
        assertFalse("Clustering direction change must change TRIE_ROWS resultMetadataId", trieId1.equals(changedTrie.metadata.getResultMetadataId()));
        assertTrue(changedTrie.layout.clusteringComponents.get(0).reversed);
    }

    @Test
    public void testFailureAfterProcessingReleasesSegments() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 10)");
        DatabaseDescriptor.setTrieReadPathEnabled(true);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);

        ResultMessage.TrieRows rows = (ResultMessage.TrieRows) executeCql(trieQueryState(), formatQuery("SELECT v FROM %s WHERE pk = 1"), PageSize.NONE, null);
        responsesToRelease.clear();
        Message.Response error = ErrorMessage.fromException(new InvalidRequestException("failed"), e -> false).message;
        // the read completed before the response was asked for, or completes after it
        for (boolean completed : new boolean[]{ true, false })
        {
            RefCountedTrieBuffer buffer;
            try (DataInputBuffer in = new DataInputBuffer(new byte[]{ 1 }))
            {
                buffer = RefCountedTrieBuffer.readPooled(in, 1);
            }
            ResultMessage pooledRows = new ResultMessage.TrieRows(rows.metadata, rows.layout, Collections.singletonList(
                ResultMessage.TrieRows.Segment.builder().rowCount(1).liveTrie(buffer).build()));

            AsyncPromise<ResultMessage> processed = new AsyncPromise<>();
            if (completed)
                processed.setSuccess(pooledRows);
            Future<Message.Response> response = AsyncStatements.respond(processed,
                                                                        result -> { throw new IllegalStateException(); },
                                                                        e -> error,
                                                                        "completed",
                                                                        true);
            assertEquals(completed, response.isDone());
            if (!completed)
                processed.setSuccess(pooledRows);
            assertEquals(error, response.getNow());
            assertEquals(0, buffer.refCount());
        }
        rows.release();
    }

    private static QueryState trieQueryState()
    {
        ClientState cs = ClientState.forExternalCalls(new InetSocketAddress("127.0.0.1", 9042));
        cs.setTrieFormatEnabled(true);
        return new QueryState(cs);
    }

    private static QueryState legacyQueryState()
    {
        ClientState cs = ClientState.forExternalCalls(new InetSocketAddress("127.0.0.1", 9042));
        cs.setTrieFormatEnabled(false);
        return new QueryState(cs);
    }

    private ResultMessage<?> executeCql(QueryState state, String cql, PageSize pageSize, PagingState pagingState)
    {
        return executeCql(state, cql, ConsistencyLevel.ONE, pageSize, pagingState);
    }

    private ResultMessage<?> executeCql(QueryState state, String cql, ConsistencyLevel cl, PageSize pageSize, PagingState pagingState)
    {
        CQLStatement stmt = QueryProcessor.parseStatement(cql, state.getClientState());
        QueryOptions opts = QueryOptions.create(cl,
                                                Collections.emptyList(),
                                                false,
                                                pageSize,
                                                pagingState,
                                                null,
                                                ProtocolVersion.V5,
                                                null);
        CoordinatorWarnings.init();
        try
        {
            ResultMessage<?> res = QueryProcessor.instance.processStatement(stmt, state, opts, Dispatcher.RequestTime.forImmediateExecution());
            if (res != null)
                responsesToRelease.add(res);
            return res;
        }
        finally
        {
            CoordinatorWarnings.reset();
        }
    }
}
