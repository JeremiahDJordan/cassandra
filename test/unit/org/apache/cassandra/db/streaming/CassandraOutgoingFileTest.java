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

package org.apache.cassandra.db.streaming;

import java.io.IOException;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import com.google.common.collect.Iterables;

import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.KeyIterator;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.net.EndpointMessagingVersions;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.CachingParams;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.async.NettyStreamingConnectionFactory;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class CassandraOutgoingFileTest
{
    public static final String KEYSPACE = "CassandraOutgoingFileTest";
    public static final String CF_STANDARD = "Standard1";
    public static final String CF_INDEXED = "Indexed1";
    public static final String CF_STANDARDLOWINDEXINTERVAL = "StandardLowIndexInterval";

    private static SSTableReader sstable;
    private static ColumnFamilyStore store;

    @BeforeClass
    public static void defineSchemaAndPrepareSSTable()
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, CF_STANDARD),
                                    SchemaLoader.compositeIndexCFMD(KEYSPACE, CF_INDEXED, true),
                                    SchemaLoader.standardCFMD(KEYSPACE, CF_STANDARDLOWINDEXINTERVAL)
                                                .minIndexInterval(8)
                                                .maxIndexInterval(256)
                                                .caching(CachingParams.CACHE_NOTHING));

        Keyspace keyspace = Keyspace.open(KEYSPACE);
        store = keyspace.getColumnFamilyStore(CF_STANDARD);

        // insert data and compact to a single sstable
        CompactionManager.instance.disableAutoCompaction();
        for (int j = 0; j < 10; j++)
        {
            new RowUpdateBuilder(store.metadata(), j, String.valueOf(j))
            .clustering("0")
            .add("val", ByteBufferUtil.EMPTY_BYTE_BUFFER)
            .build()
            .applyUnsafe();
        }
        Util.flush(store);
        CompactionManager.instance.performMaximal(store);

        sstable = store.getLiveSSTables().iterator().next();
    }

    @Test
    public void testReceiver() throws UnknownHostException
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        try
        {
            assertSame(CassandraOutgoingFile.Receiver.ENTIRE, CassandraOutgoingFile.Receiver.of(FBUtilities.getBroadcastAddressAndPort()));
            CassandraOutgoingFile.Receiver unknown = CassandraOutgoingFile.Receiver.of(peer);
            assertNotNull(unknown.refusal);
            assertFalse(unknown.entireBigP);
            for (int version : new int[]{ MessagingService.VERSION_60, MessagingService.VERSION_DS_30 })
            {
                versions.set(peer, version);
                assertSame(String.valueOf(version), CassandraOutgoingFile.Receiver.ENTIRE, CassandraOutgoingFile.Receiver.of(peer));
            }
            for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_50, MessagingService.VERSION_DS_21 })
            {
                versions.set(peer, version);
                CassandraOutgoingFile.Receiver receiver = CassandraOutgoingFile.Receiver.of(peer);
                assertTrue(String.valueOf(version), receiver.entireBtiD);
                assertFalse(String.valueOf(version), receiver.entireBigP);
                assertNull(String.valueOf(version), receiver.refusal);
            }
            versions.set(peer, MessagingService.VERSION_DS_20);
            assertSame(CassandraOutgoingFile.Receiver.PARTITIONS, CassandraOutgoingFile.Receiver.of(peer));
            for (int version : new int[]{ MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_12, MessagingService.VERSION_DSE_68 })
            {
                versions.set(peer, version);
                CassandraOutgoingFile.Receiver receiver = CassandraOutgoingFile.Receiver.of(peer);
                assertFalse(String.valueOf(version), receiver.entireBtiD);
                assertFalse(String.valueOf(version), receiver.entireBigP);
                assertNotNull(String.valueOf(version), receiver.refusal);
            }
        }
        finally
        {
            versions.reset(peer);
        }
    }

    /**
     * An entire bti "da" sstable is streamed by partitions to a peer that doesn't read it, entire to the others.
     */
    @Test
    public void testEntireBtiDaToPeerThatDoesntReadIt()
    {
        Assume.assumeTrue("the sstable is a bti da one", sstable.descriptor.version.toFormatAndVersionString().equals("bti-da"));
        List<Range<Token>> requestedRanges = Arrays.asList(new Range<>(store.getPartitioner().getMinimumToken(), sstable.getLast().getToken()));
        List<SSTableReader.PartitionPositionBounds> sections = sstable.getPositionsForRanges(requestedRanges);
        for (CassandraOutgoingFile.Receiver receiver : new CassandraOutgoingFile.Receiver[]{ CassandraOutgoingFile.Receiver.ENTIRE, CassandraOutgoingFile.Receiver.PARTITIONS })
        {
            CassandraOutgoingFile cof = new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, sstable.ref(), sections,
                                                                  requestedRanges, sstable.estimatedKeys(), receiver);
            try
            {
                assertEquals(receiver.entireBtiD, cof.computeShouldStreamEntireSSTables());
            }
            finally
            {
                cof.releaseStreamRebuildStatus();
                cof.getRef().release();
            }
        }
    }

    /**
     * An entire bti "da" sstable planned for a peer that reads it fails before anything is sent if the stream's
     * messaging version is one whose nodes don't read it.
     */
    @Test
    public void testEntireBtiDaRefusedAtSendToPeerThatDoesntReadIt() throws UnknownHostException
    {
        Assume.assumeTrue("the sstable is a bti da one", sstable.descriptor.version.toFormatAndVersionString().equals("bti-da"));
        List<Range<Token>> requestedRanges = Arrays.asList(new Range<>(store.getPartitioner().getMinimumToken(), sstable.getLast().getToken()));
        List<SSTableReader.PartitionPositionBounds> sections = sstable.getPositionsForRanges(requestedRanges);
        CassandraOutgoingFile cof = new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, sstable.ref(), sections,
                                                              requestedRanges, sstable.estimatedKeys(), CassandraOutgoingFile.Receiver.ENTIRE);
        try
        {
            assertTrue(cof.computeShouldStreamEntireSSTables());
            StreamSession session = new StreamSession(StreamOperation.BOOTSTRAP, InetAddressAndPort.getByName("127.0.0.2"),
                                                      new NettyStreamingConnectionFactory(), null, MessagingService.current_version,
                                                      false, 0, null, PreviewKind.NONE);
            for (int version : new int[]{ MessagingService.VERSION_DS_20, MessagingService.VERSION_DS_12 })
            {
                assertThatThrownBy(() -> cof.write(session, null, version))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("whose messaging version is now " + version);
            }
        }
        finally
        {
            cof.releaseStreamRebuildStatus();
            cof.getRef().release();
        }
    }

    @Test
    public void testBtiDaPartitionsRefusedAtSendToPeerThatDoesntReadIt() throws UnknownHostException
    {
        Assume.assumeTrue("the sstable is a bti da one", sstable.descriptor.version.toFormatAndVersionString().equals("bti-da"));
        List<Range<Token>> requestedRanges = Arrays.asList(new Range<>(store.getPartitioner().getMinimumToken(), sstable.getLast().getToken()));
        List<SSTableReader.PartitionPositionBounds> sections = sstable.getPositionsForRanges(requestedRanges);
        CassandraOutgoingFile cof = new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, sstable.ref(), sections,
                                                              requestedRanges, sstable.estimatedKeys(), CassandraOutgoingFile.Receiver.PARTITIONS);
        try
        {
            assertFalse(cof.computeShouldStreamEntireSSTables());
            StreamSession session = new StreamSession(StreamOperation.BOOTSTRAP, InetAddressAndPort.getByName("127.0.0.2"),
                                                      new NettyStreamingConnectionFactory(), null, MessagingService.current_version,
                                                      false, 0, null, PreviewKind.NONE);
            assertThatThrownBy(() -> cof.write(session, null, MessagingService.VERSION_DS_12))
            .isInstanceOf(IOException.class)
            .hasMessageContaining("whose messaging version " + MessagingService.VERSION_DS_12 + " doesn't read it");
        }
        finally
        {
            cof.getRef().release();
        }
    }

    /**
     * While the messaging version of a peer isn't known, a follower's session plans an entire bti "da" sstable by the
     * version of the peer's stream initialization, and an initiator's session, made before it connects, refuses it.
     */
    @Test
    public void testPlanningForPeerOfUnknownVersion() throws UnknownHostException
    {
        Assume.assumeTrue("the sstable is a bti da one", sstable.descriptor.version.toFormatAndVersionString().equals("bti-da"));
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.3");
        MessagingService.instance().versions.reset(peer);
        Token min = store.getPartitioner().getMinimumToken();
        RangesAtEndpoint ranges = RangesAtEndpoint.toDummyList(Collections.singleton(new Range<>(min, min)));
        for (boolean follower : new boolean[]{ false, true })
        {
            StreamSession session = new StreamSession(StreamOperation.BOOTSTRAP, peer, new NettyStreamingConnectionFactory(), null,
                                                      MessagingService.current_version, follower, 0, null, PreviewKind.NONE);
            CassandraOutgoingFile cof = CassandraOutgoingFile.fromStream(Iterables.getOnlyElement(store.getStreamManager().createOutgoingStreams(session, ranges, ActiveRepairService.NO_PENDING_REPAIR, PreviewKind.NONE)));
            try
            {
                if (follower)
                    cof.checkCanSend();
                else
                    assertThatThrownBy(cof::checkCanSend).isInstanceOf(IllegalStateException.class);
            }
            finally
            {
                cof.releaseStreamRebuildStatus();
                cof.getRef().release();
            }
        }
    }

    /**
     * The nodes of the DataStax versions before 5.0 read an entire bti "cc" sstable, not a "da" one.
     */
    @Test
    public void testReadsEntireAtDataStaxVersionsBefore50()
    {
        Version cc = BtiFormat.getInstance().getVersion("cc");
        Version da = BtiFormat.getInstance().getVersion("da");
        for (int version : new int[]{ MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_12 })
        {
            assertTrue(String.valueOf(version), CassandraOutgoingFile.Receiver.readsEntireAt(version, cc));
            assertFalse(String.valueOf(version), CassandraOutgoingFile.Receiver.readsEntireAt(version, da));
        }
    }

    @Test
    public void validateFullyContainedIn_SingleContiguousRange_Succeeds()
    {
        List<Range<Token>> requestedRanges = Arrays.asList(new Range<>(store.getPartitioner().getMinimumToken(), sstable.getLast().getToken()));

        List<SSTableReader.PartitionPositionBounds> sections = sstable.getPositionsForRanges(requestedRanges);
        CassandraOutgoingFile cof = new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, sstable.ref(),
                                                              sections,
                                                              requestedRanges, sstable.estimatedKeys());

        assertTrue(cof.contained(sections, sstable));
    }

    @Test
    public void validateFullyContainedIn_PartialOverlap_Fails() throws IOException
    {
        List<Range<Token>> requestedRanges = Arrays.asList(new Range<>(store.getPartitioner().getMinimumToken(), getTokenAtIndex(2)));

        List<SSTableReader.PartitionPositionBounds> sections = sstable.getPositionsForRanges(requestedRanges);
        CassandraOutgoingFile cof = new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, sstable.ref(),
                                                              sections,
                                                              requestedRanges, sstable.estimatedKeys());

        assertFalse(cof.contained(sections, sstable));
    }

    @Test
    public void validateFullyContainedIn_SplitRange_Succeeds() throws IOException
    {
        List<Range<Token>> requestedRanges = Arrays.asList(new Range<>(store.getPartitioner().getMinimumToken(), getTokenAtIndex(4)),
                                                         new Range<>(getTokenAtIndex(2), getTokenAtIndex(6)),
                                                         new Range<>(getTokenAtIndex(5), sstable.getLast().getToken()));
        requestedRanges = Range.normalize(requestedRanges);

        List<SSTableReader.PartitionPositionBounds> sections = sstable.getPositionsForRanges(requestedRanges);
        CassandraOutgoingFile cof = new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, sstable.ref(),
                                                              sections,
                                                              requestedRanges, sstable.estimatedKeys());

        assertTrue(cof.contained(sections, sstable));
    }

    private DecoratedKey getKeyAtIndex(int i) throws IOException
    {
        int count = 0;
        DecoratedKey key;

        try (KeyIterator iter = sstable.keyIterator())
        {
            do
            {
                key = iter.next();
                count++;
            } while (iter.hasNext() && count < i);
        }
        catch (IOException e)
        {
            throw new RuntimeException(e);
        }
        return key;
    }

    private Token getTokenAtIndex(int i) throws IOException
    {
        return getKeyAtIndex(i).getToken();
    }
}
