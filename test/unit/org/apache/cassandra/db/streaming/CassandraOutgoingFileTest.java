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
import java.util.List;
import java.util.Map;

import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.KeyIterator;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.CachingParams;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.async.NettyStreamingConnectionFactory;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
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

    /**
     * An entire bti sstable is streamed by partitions to a peer that doesn't read it, entire to the others.
     */
    @Test
    public void testEntireBtiToPeerThatDoesntReadIt()
    {
        Assume.assumeTrue("the sstable is bti da or ea", sstable.descriptor.version.toFormatAndVersionString().matches("bti-[de]a"));
        List<Range<Token>> requestedRanges = Arrays.asList(new Range<>(store.getPartitioner().getMinimumToken(), sstable.getLast().getToken()));
        List<SSTableReader.PartitionPositionBounds> sections = sstable.getPositionsForRanges(requestedRanges);
        for (CassandraOutgoingFile.Receiver receiver : new CassandraOutgoingFile.Receiver[]{ CassandraOutgoingFile.Receiver.ENTIRE, CassandraOutgoingFile.Receiver.PARTITIONS })
        {
            CassandraOutgoingFile cof = new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, sstable.ref(), sections,
                                                                  requestedRanges, sstable.estimatedKeys(), receiver);
            try
            {
                assertEquals(receiver == CassandraOutgoingFile.Receiver.ENTIRE, cof.computeShouldStreamEntireSSTables());
            }
            finally
            {
                cof.releaseStreamRebuildStatus();
                cof.getRef().release();
            }
        }
    }

    /**
     * An entire bti sstable planned for a peer that reads it fails before anything is sent if the stream's
     * messaging version is one whose nodes don't read it.
     */
    @Test
    public void testEntireBtiRefusedAtSendToPeerThatDoesntReadIt() throws UnknownHostException
    {
        Assume.assumeTrue("the sstable is bti da or ea", sstable.descriptor.version.toFormatAndVersionString().matches("bti-[de]a"));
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
            int[] versions = sstable.descriptor.version.version.equals("ea")
                             ? new int[]{ MessagingService.VERSION_DS_20, MessagingService.VERSION_DS_12, MessagingService.VERSION_DS_22, MessagingService.VERSION_50 }
                             : new int[]{ MessagingService.VERSION_DS_20, MessagingService.VERSION_DS_12 };
            for (int version : versions)
            {
                assertThatThrownBy(() -> cof.write(session, null, version))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("at messaging version " + version);
            }
        }
        finally
        {
            cof.releaseStreamRebuildStatus();
            cof.getRef().release();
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

    @Test
    public void unavailableIndexPreventsEntireSSTableStreaming()
    {
        assertTrue(numStreamedFiles() > 1);

        IndexMetadata index = IndexMetadata.fromSchemaMetadata("unavailable_idx", IndexMetadata.Kind.CUSTOM,
                                                               Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, "NoSuchIndex",
                                                                      IndexTarget.TARGET_OPTION_NAME, "val"));
        store.indexManager.addIndex(index, false);
        try
        {
            assertEquals(1, numStreamedFiles());
        }
        finally
        {
            store.indexManager.removeIndex(index.name);
        }
        assertTrue(numStreamedFiles() > 1);
    }

    private static int numStreamedFiles()
    {
        List<Range<Token>> requestedRanges = Arrays.asList(new Range<>(store.getPartitioner().getMinimumToken(), sstable.getLast().getToken()));
        CassandraOutgoingFile cof = new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, sstable.ref(),
                                                              sstable.getPositionsForRanges(requestedRanges),
                                                              requestedRanges, sstable.estimatedKeys());
        int numFiles = cof.getNumFiles();
        cof.finish();
        return numFiles;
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
