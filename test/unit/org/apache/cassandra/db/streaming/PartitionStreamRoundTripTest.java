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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import com.google.common.collect.Iterables;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SSTableSimpleIterator;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.io.sstable.SSTableUtils;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.RebufferingInputStream;
import org.apache.cassandra.io.util.TrackedDataInputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamReaderTest;
import org.apache.cassandra.streaming.StreamingDataOutputPlusFixed;
import org.apache.cassandra.streaming.compress.StreamCompressionInputStream;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.ChecksumType;

import static org.assertj.core.api.Assertions.assertThat;

/** Compare the receiver's partitions with a scan of exactly the ranges requested from the sender. */
public class PartitionStreamRoundTripTest extends CQLTester
{
    @Test
    public void testComplexDataLz4() throws Throwable
    {
        run("{'class': 'LZ4Compressor'}");
    }

    @Test
    public void testComplexDataUncompressed() throws Throwable
    {
        run("{'enabled': 'false'}");
    }

    @Test
    public void testCounters() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, c counter, d counter, PRIMARY KEY (pk, ck)) WITH compression = {'class': 'LZ4Compressor'}");
        for (int pk = 0; pk < 24; pk++)
            for (int ck = 0; ck < 5; ck++)
                execute("UPDATE %s SET c = c + ?, d = d + 1 WHERE pk = ? AND ck = ?", (long) ck + 1, pk, ck);
        flush();
        check();
    }

    private void run(String compression) throws Throwable
    {
        String type = createType("CREATE TYPE %s (x int, y text)");
        createTable("CREATE TABLE %s (pk int, ck int, s int static, s2 set<int> static, v text, l list<int>, m map<int, text>, st set<text>, b blob, " +
                    "u " + type + ", vec vector<float, 2>, PRIMARY KEY (pk, ck)) WITH compression = " + compression);
        ByteBuffer big = ByteBuffer.allocate(200_000);
        for (int i = 0; i < big.capacity(); i++)
            big.put(i, (byte) (i * 31));
        for (int pk = 0; pk < 24; pk++)
        {
            execute("INSERT INTO %s (pk, s, s2) VALUES (?, ?, {1, 2})", pk, pk);
            for (int ck = 0; ck < 20; ck++)
            {
                if (ck % 3 == 0)
                    execute("INSERT INTO %s (pk, ck, v, l, m, st) VALUES (?, ?, ?, [1, 2], {1: 'a', 2: 'b'}, {'x'}) USING TTL 100000", pk, ck, "v" + ck);
                else
                    execute("INSERT INTO %s (pk, ck, v, l, m, st) VALUES (?, ?, ?, [3], {3: 'c'}, {'y', 'z'})", pk, ck, "v" + ck);
            }
            execute("UPDATE %s SET u = {x: 1, y: 'two'}, vec = [1, 2] WHERE pk = ? AND ck = 1", pk);
            execute("DELETE FROM %s WHERE pk = ? AND ck = 5", pk);
            execute("DELETE m[1] FROM %s WHERE pk = ? AND ck = 3", pk);
            execute("UPDATE %s SET l = [7, 8] WHERE pk = ? AND ck = 4", pk);
            execute("UPDATE %s USING TTL 50000 SET v = 'ttl' WHERE pk = ? AND ck = 6", pk);
            if (pk % 2 == 0)
                execute("DELETE FROM %s WHERE pk = ? AND ck > 15", pk);
            if (pk % 5 == 0)
                execute("DELETE FROM %s WHERE pk = ? AND ck >= 8 AND ck < 11", pk);
            if (pk == 7)
                execute("INSERT INTO %s (pk, ck, b) VALUES (?, 100, ?)", pk, big);
            if (pk % 10 == 9)
            {
                execute("DELETE FROM %s USING TIMESTAMP 1000 WHERE pk = ?", pk);
                execute("DELETE FROM %s WHERE pk = ?", pk);
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, 'after')", pk);
            }
            if (pk % 7 == 3)
                execute("DELETE st FROM %s WHERE pk = ? AND ck = 2", pk);
        }
        flush();
        check();
    }

    @Test
    public void testDroppedColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int, old_value text)");
        execute("INSERT INTO %s (pk, v, old_value) VALUES (1, 2, 'dropped')");
        flush();
        alterTable("ALTER TABLE %s DROP old_value");
        SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        Token min = sstable.getPartitioner().getMinimumToken();
        checkStream(sstable, List.of(new Range<>(min, min)), MessagingService.VERSION_DS_12);
    }

    private void check() throws Exception
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader flushed = Iterables.getOnlyElement(cfs.getLiveSSTables());
        List<Token> tokens = new ArrayList<>();
        try (ISSTableScanner scanner = flushed.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    tokens.add(partition.partitionKey().getToken());
                }
            }
        }
        Token min = flushed.getPartitioner().getMinimumToken();
        List<Range<Token>> all = List.of(new Range<>(min, min));
        List<Range<Token>> parts = Range.normalize(List.of(new Range<>(tokens.get(1), tokens.get(8)),
                                                          new Range<>(tokens.get(12), tokens.get(18))));
        for (Version source : List.of(BigFormat.getInstance().getVersion("pa"), BigFormat.getInstance().getVersion("oa"),
                                      BtiFormat.getInstance().getVersion("da")))
        {
            SSTableReader sstable = copy(cfs, flushed, source);
            try
            {
                assertThat(sstable.getPositionsForRanges(parts)).hasSize(2);
                for (int protocol : new int[]{ MessagingService.VERSION_50, MessagingService.VERSION_40, MessagingService.VERSION_DS_20,
                                               MessagingService.VERSION_DS_21, MessagingService.VERSION_DS_12 })
                {
                    checkStream(sstable, all, protocol);
                    checkStream(sstable, parts, protocol);
                }
            }
            finally
            {
                sstable.selfRef().release();
                sstable.components().forEach(c -> sstable.descriptor.fileFor(c).deleteOnExit());
            }
        }
    }

    private static SSTableReader copy(ColumnFamilyStore cfs, SSTableReader flushed, Version version) throws IOException
    {
        SequenceBasedSSTableId id = new SequenceBasedSSTableId(1);
        Descriptor descriptor = new Descriptor(version, SSTableUtils.tempSSTableFile(cfs.getKeyspaceName(), cfs.getTableName(), id).parent(),
                                               cfs.getKeyspaceName(), cfs.getTableName(), id);
        try (ISSTableScanner scanner = flushed.getScanner())
        {
            return Iterables.getOnlyElement(SSTableUtils.prepare().ks(cfs.getKeyspaceName()).cf(cfs.getTableName()).dest(descriptor)
                                                        .write(100, new SSTableUtils.Appender()
            {
                @Override
                public SerializationHeader header()
                {
                    return flushed.header;
                }

                @Override
                public boolean append(SSTableTxnWriter writer)
                {
                    if (!scanner.hasNext())
                        return false;
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        writer.append(partition);
                    }
                    return true;
                }
            }));
        }
    }

    private static void checkStream(SSTableReader sstable, List<Range<Token>> ranges, int protocol) throws Exception
    {
        // Like sstableloader, plan before the receiving node's version is known.
        CassandraOutgoingFile file = new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, sstable.ref(), sstable.getPositionsForRanges(ranges),
                                                               ranges, sstable.estimatedKeysForRanges(ranges), CassandraOutgoingFile.Receiver.PARTITIONS);
        try (StreamingDataOutputPlusFixed out = PartitionStreamWriterTest.output();
             ISSTableScanner expected = sstable.getScanner(ranges))
        {
            file.write(StreamReaderTest.setupStreamingSessionForTest(), out, protocol);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                CassandraStreamHeader header = CassandraStreamHeader.serializer.deserialize(in, protocol);
                assertThat(header.isEntireSSTable).isFalse();
                SerializationHeader columns = header.serializationHeader.toHeader("stream", sstable.metadata(), header.version, false);
                DeserializationHelper helper = new DeserializationHelper(sstable.metadata(), header.version.correspondingMessagingVersion(),
                                                                        DeserializationHelper.Flag.PRESERVE_SIZE);
                try (RebufferingInputStream data = header.isCompressed()
                                                   ? new CompressedInputStream(in, header.compressionInfo, null, ChecksumType.CRC32, () -> 1)
                                                   : new StreamCompressionInputStream(in, protocol))
                {
                    TrackedDataInputPlus input = new TrackedDataInputPlus(data);
                    for (SSTableReader.PartitionPositionBounds section : header.sections)
                    {
                        if (header.isCompressed())
                            ((CompressedInputStream) data).position(section.lowerPosition);
                        input.reset(0);
                        long length = section.upperPosition - section.lowerPosition;
                        while (input.getBytesRead() < length)
                        {
                            try (UnfilteredRowIterator partition = expected.next())
                            {
                                assertThat(ByteBufferUtil.readWithShortLength(input)).isEqualTo(partition.partitionKey().getKey());
                                DeletionTime deletion = DeletionTime.getSerializer(header.version).deserialize(input);
                                assertThat(deletion).isEqualTo(partition.partitionLevelDeletion());
                                SSTableSimpleIterator rows = SSTableSimpleIterator.create(sstable.metadata(), input, columns, helper, deletion);
                                assertThat(rows.readStaticRow()).isEqualTo(partition.staticRow());
                                while (partition.hasNext())
                                    assertThat(rows.next()).isEqualTo(partition.next());
                                assertThat(rows.hasNext()).isFalse();
                            }
                        }
                        assertThat(input.getBytesRead()).isEqualTo(length);
                    }
                }
                assertThat(expected.hasNext()).isFalse();
                assertThat(in.available()).isZero();
            }
        }
        finally
        {
            file.finish();
        }
    }
}
