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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.List;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.IncompatibleMessagingVersionException;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class SortedReadCommandTest extends CQLTester
{
    private static final int[] VERSIONS = { MessagingService.VERSION_DS_20, MessagingService.VERSION_DS_22, MessagingService.VERSION_DS_23 };

    private PartitionRangeReadCommand query;

    @Before
    public void createQuery()
    {
        createTable("CREATE TABLE %s (k int, c text, v int, x int, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX v_idx ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX x_idx ON %s(x) USING 'StorageAttachedIndex'");
        query = (PartitionRangeReadCommand) parseReadCommand("SELECT k, x FROM %s WHERE x = 1 AND token(k) > 0 ORDER BY v DESC LIMIT 100");
    }

    @Test
    public void testHitsOfRanges() throws IOException
    {
        ReplicatedRanges ranges = new ReplicatedRanges();
        ranges.add(token(1), token(10));
        ranges.add(token(20), token(30));
        ReplicatedRanges rangesWithRows = new ReplicatedRanges();
        rangesWithRows.add(token(20), token(30));
        SortedReadCommand command = SortedReadCommand.hitsOfRanges(query, query.dataRange(), ranges, rangesWithRows, 7, place(), 1000, MessagingService.current_version, 5);

        SortedReadCommand read = roundTrip(command);
        assertThat(read.toUnredactedCQLString()).isEqualTo(query.toUnredactedCQLString());
        assertThat(read.limits().count()).isEqualTo(100);
        assertThat(read.rowLimit()).isEqualTo(7);
        assertThat(read.replicatedRanges()).isEqualTo(ranges);
        assertThat(read.after()).isEqualTo(place());
        assertThat(read.maxRowBytes()).isEqualTo(1000);
        assertThat(read.digestVersion()).isEqualTo(MessagingService.current_version);
        assertThat(read.page()).isEqualTo(5);
        assertThat(read.rowKeys()).isNull();
        assertThat(read.indexQueryPlan().isTopK()).isTrue();
        assertThat(read.wantsRow(key(20))).isFalse();
        assertThat(read.wantsRow(key(30))).isTrue();
        assertThat(read.wantsRow(key(5))).isFalse();
    }

    @Test
    public void testFirstHitsOfWholeRange() throws IOException
    {
        SortedReadCommand read = roundTrip(SortedReadCommand.hitsOfRanges(query, query.dataRange(), null, null, 100, null, 0, 0, 0));
        assertThat(read.replicatedRanges()).isNull();
        assertThat(read.after()).isNull();
        assertThat(read.digestVersion()).isZero();
        assertThat(read.wantsRow(key(5))).isTrue();
    }

    @Test
    public void testHitsOfPartitions() throws IOException
    {
        List<DecoratedKey> partitions = partitions(1, 2, 3);
        BitSet withRows = new BitSet();
        withRows.set(1);
        SortedReadCommand read = roundTrip(SortedReadCommand.hitsOfPartitions(query, partitions, query.clusteringIndexFilter(partition(1)), withRows, 10, place(), 1000, 0, 1));
        assertThat(read.ranges()).extracting(range -> range.keyRange().left).containsExactlyElementsOf(partitions);
        assertThat(partitions).filteredOn(read::wantsRow).containsExactly(partitions.get(1));
        assertThat(partitions).allMatch(read::selectsKey);
        assertThat(read.wantsRow(partition(4))).isFalse();
        assertThat(read.selectsKey(partition(4))).isFalse();
    }

    @Test
    public void testRows() throws IOException
    {
        List<RowKey> keys = List.of(rowKey(1, "a"), rowKey(1, ""), rowKey(2, "b\0"));
        SortedReadCommand read = roundTrip(SortedReadCommand.rows(query, keys, 1000, 1));
        assertThat(read.rowKeys()).isEqualTo(keys);
        assertThat(read.columnFilter()).isEqualTo(query.columnFilter());
        assertThat(read.rowFilter().isEmpty()).isTrue();
        assertThat(read.indexQueryPlan()).isNull();
    }

    @Test
    public void testOtherVersions()
    {
        SortedReadCommand command = SortedReadCommand.hitsOfRanges(query, query.dataRange(), null, null, 100, null, 0, 0, 0);
        for (int version : new int[]{ MessagingService.VERSION_50, MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_30 })
            assertThatThrownBy(() -> serialize(ReadCommand.serializer, command, version)).isInstanceOf(IncompatibleMessagingVersionException.class);
    }

    @Test
    public void testLimitsOfTheQuery() throws IOException
    {
        PartitionRangeReadCommand limited = (PartitionRangeReadCommand) parseReadCommand("SELECT * FROM %s ORDER BY v PER PARTITION LIMIT 2 LIMIT 50");
        SortedReadCommand read = roundTrip(SortedReadCommand.hitsOfRanges(limited, limited.dataRange(), null, null, 30, null, 0, 0, 0));
        assertThat(read.limits().count()).isEqualTo(50);
        assertThat(read.limits().perPartitionCount()).isEqualTo(2);
        assertThat(read.rowLimit()).isEqualTo(30);
    }

    /**
     * These parts of a query can't be sent to an earlier version in an ordinary read.
     */
    @Test
    public void testPartsOfTheNewestVersion() throws IOException
    {
        for (String select : new String[]{ "SELECT * FROM %s ORDER BY v NULLS FIRST LIMIT 10",
                                           "SELECT * FROM %s WHERE x IS NOT NULL ORDER BY v LIMIT 10",
                                           "SELECT * FROM %s WHERE x IS NULL ORDER BY v DESC LIMIT 10" })
        {
            PartitionRangeReadCommand all = (PartitionRangeReadCommand) parseReadCommand(select);
            SortedReadCommand read = roundTrip(SortedReadCommand.hitsOfRanges(all, all.dataRange(), null, null, 10, null, 0, 0, 0));
            assertThat(read.toUnredactedCQLString()).isEqualTo(all.toUnredactedCQLString());
        }
    }

    /**
     * Of a later version, or cut off.
     */
    @Test
    public void testDamagedCommands() throws IOException
    {
        ReplicatedRanges ranges = new ReplicatedRanges();
        ranges.add(token(1), token(10));
        List<SortedReadCommand> commands = List.of(SortedReadCommand.hitsOfRanges(query, query.dataRange(), ranges, ranges, 7, place(), 1000, 0, 5),
                                                   SortedReadCommand.hitsOfPartitions(query, partitions(1, 2, 3), query.clusteringIndexFilter(partition(1)), new BitSet(), 10, null, 0, 0, 1),
                                                   SortedReadCommand.rows(query, List.of(rowKey(1, "a")), 1000, 1));
        for (SortedReadCommand command : commands)
        {
            byte[] bytes = serialize(SortedReadCommandTest::serializeSelection, command);
            // two forms, and ranges beside another form
            for (int flags : new int[]{ 0x7F, 0x03, 0x05, 0x0A })
            {
                byte[] damaged = bytes.clone();
                damaged[0] = (byte) flags;
                assertThatThrownBy(() -> deserializeSelection(damaged)).isInstanceOf(IOException.class).hasMessageContaining("Unknown flags");
            }
            // of the index
            byte[] damaged = bytes.clone();
            damaged[damaged.length - 1] = 1;
            assertThatThrownBy(() -> deserializeSelection(damaged)).isInstanceOf(IOException.class);
            for (int length = 0; length < bytes.length; length++)
            {
                byte[] shorter = Arrays.copyOf(bytes, length);
                assertThatThrownBy(() -> deserializeSelection(shorter)).isInstanceOf(IOException.class);
            }
        }
    }

    @Test
    public void testDamagedPartitions() throws IOException
    {
        List<DecoratedKey> partitions = partitions(1, 2, 3);
        Collections.reverse(partitions);
        BitSet other = new BitSet();
        other.set(3);
        for (SortedReadCommand command : List.of(SortedReadCommand.hitsOfPartitions(query, partitions, query.clusteringIndexFilter(partition(1)), new BitSet(), 10, null, 0, 0, 1),
                                                 SortedReadCommand.hitsOfPartitions(query, partitions(1, 2, 3), query.clusteringIndexFilter(partition(1)), other, 10, null, 0, 0, 1)))
        {
            byte[] bytes = serialize(SortedReadCommandTest::serializeSelection, command);
            assertThatThrownBy(() -> deserializeSelection(bytes)).isInstanceOf(IOException.class);
        }
    }

    @Test
    public void testUnknownIndex() throws IOException
    {
        byte[] command = serialize(ReadCommand.serializer, SortedReadCommand.hitsOfRanges(query, query.dataRange(), null, null, 100, place(), 0, 0, 0), MessagingService.current_version);
        dropIndex("DROP INDEX %s.v_idx");
        ReadCommand read = ReadCommand.serializer.deserialize(new DataInputBuffer(command), MessagingService.current_version);
        try (ReadExecutionController controller = read.executionController())
        {
            assertThatThrownBy(() -> read.executeLocally(controller)).isInstanceOf(IndexNotAvailableException.class);
        }
    }

    @Test
    public void testDamagedResponse() throws IOException
    {
        byte[] bytes = serialize(SortedReadResponse.serializer, SortedReadResponse.ofHits(List.of(new SortedReadResponse.Hit(place(), null, null)), true, 0), MessagingService.current_version);
        // the flags of the answer, and of its hit
        for (int position : new int[]{ 0, bytes.length - 2 })
        {
            byte[] damaged = bytes.clone();
            damaged[position] = 8;
            assertThatThrownBy(() -> SortedReadResponse.serializer.deserialize(new DataInputBuffer(damaged), MessagingService.current_version))
            .isInstanceOf(IOException.class).hasMessageContaining("Unknown flags");
        }
    }

    /**
     * Only the first hits of one replica have it.
     */
    @Test
    public void testTotal() throws IOException
    {
        BitSet withRows = new BitSet();
        SortedReadCommand first = SortedReadCommand.hitsOfRanges(query, query.dataRange(), null, null, 100, null, 0, 0, 0);
        assertThat(roundTrip(first).wantsTotal()).isFalse();
        assertThat(roundTrip(first.withTotal()).wantsTotal()).isTrue();
        assertThat(roundTrip(SortedReadCommand.hitsOfPartitions(query, partitions(1, 2), query.clusteringIndexFilter(partition(1)), withRows, 10, null, 0, 0, 1).withTotal()).wantsTotal()).isTrue();

        for (SortedReadCommand command : List.of(SortedReadCommand.hitsOfRanges(query, query.dataRange(), null, null, 100, place(), 0, 0, 0),
                                                 SortedReadCommand.hitsOfRanges(query, query.dataRange(), null, null, 100, null, 0, MessagingService.current_version, 0),
                                                 SortedReadCommand.rows(query, List.of(rowKey(1, "a")), 1000, 1)))
        {
            byte[] bytes = serialize(SortedReadCommandTest::serializeSelection, command);
            bytes[0] |= 0x40;
            assertThatThrownBy(() -> deserializeSelection(bytes)).isInstanceOf(IOException.class).hasMessageContaining("can't have a total");
        }
    }

    @Test
    public void testResponseWithTotals() throws IOException
    {
        List<SortedReadResponse.Hit> hits = List.of(new SortedReadResponse.Hit(place(), null, null));
        for (int version : VERSIONS)
        {
            SortedReadResponse read = roundTrip(SortedReadResponse.ofHits(hits, false, 2, new long[]{ 0, 1L << 40 }), version);
            assertThat(read.totals).containsExactly(0, 1L << 40);
            assertThat(read.isLast).isFalse();
            assertThat(read.hits).hasSize(1);
            assertThat(roundTrip(SortedReadResponse.ofHits(hits, true, 2), version).totals).isNull();
        }
        byte[] bytes = serialize(SortedReadResponse.serializer, SortedReadResponse.ofHits(hits, true, 0, new long[]{ 5 }), MessagingService.current_version);
        byte[] negative = serialize(SortedReadResponse.serializer, SortedReadResponse.ofHits(hits, true, 0, new long[]{ -5 }), MessagingService.current_version);
        assertThatThrownBy(() -> SortedReadResponse.serializer.deserialize(new DataInputBuffer(negative), MessagingService.current_version)).isInstanceOf(IOException.class);
        // the flags of the counts
        bytes[bytes.length - 3] = 2;
        assertThatThrownBy(() -> SortedReadResponse.serializer.deserialize(new DataInputBuffer(bytes), MessagingService.current_version))
        .isInstanceOf(IOException.class).hasMessageContaining("Unknown flags");
    }

    @Test
    public void testResponse() throws Throwable
    {
        execute("INSERT INTO %s (k, c, v, x) VALUES (1, 'a', 2, 1)");
        ReadCommand all = parseReadCommand("SELECT * FROM %s");
        ReadResponse row;
        try (ReadExecutionController controller = all.executionController())
        {
            row = all.createResponse(all.executeLocally(controller), controller.getRepairedDataInfo());
        }
        ByteBuffer digest = row.digest(all);
        List<SortedReadResponse.Hit> hits = List.of(new SortedReadResponse.Hit(place(), digest, row),
                                                    new SortedReadResponse.Hit(place(), digest, null),
                                                    new SortedReadResponse.Hit(place(), null, row),
                                                    new SortedReadResponse.Hit(place(), null, null));
        for (int version : VERSIONS)
        {
            SortedReadResponse read = roundTrip(SortedReadResponse.ofHits(hits, true, 300), version);
            assertThat(read.rowsLeftOut).isEqualTo(300);
            assertThat(read.isLast).isTrue();
            assertThat(read.rows).isEmpty();
            assertThat(read.hits).extracting(hit -> hit.place).containsOnly(place()).hasSize(4);
            assertThat(read.hits).extracting(hit -> hit.digest).containsExactly(digest, digest, null, null);
            assertThat(read.hits).extracting(hit -> hit.row == null ? null : hit.row.digest(all)).containsExactly(digest, null, digest, null);

            read = roundTrip(SortedReadResponse.ofRows(List.of(row)), version);
            assertThat(read.hits).isEmpty();
            assertThat(read.isLast).isFalse();
            assertThat(read.rows).extracting(response -> response.digest(all)).containsExactly(digest);
        }
    }

    private static void serializeSelection(SortedReadCommand command, DataOutputPlus out) throws IOException
    {
        command.serializeSelection(out, SortedReadCommand.VERSION);
    }

    private ReadCommand deserializeSelection(byte[] bytes) throws IOException
    {
        return SortedReadCommand.selectionDeserializer.deserialize(new DataInputBuffer(bytes), SortedReadCommand.VERSION, false, 0, false, query.metadata(), query.nowInSec(),
                                                                   query.columnFilter(), query.rowFilter(), query.limits(), query.indexQueryPlan());
    }

    private interface Writer<T>
    {
        void write(T value, DataOutputPlus out) throws IOException;
    }

    private static <T> byte[] serialize(Writer<T> writer, T value) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            writer.write(value, out);
            return out.toByteArray();
        }
    }

    private List<DecoratedKey> partitions(int... keys)
    {
        List<DecoratedKey> partitions = new ArrayList<>();
        for (int key : keys)
            partitions.add(partition(key));
        Collections.sort(partitions);
        return partitions;
    }

    private SortedPlace place()
    {
        return new SortedPlace(new byte[]{ 1, 0, -1 }, rowKey(3, "c"));
    }

    private RowKey rowKey(int partition, String clustering)
    {
        return RowKey.of(partition(partition), Clustering.make(UTF8Type.instance.decompose(clustering)), query.metadata().comparator);
    }

    private DecoratedKey partition(int key)
    {
        return query.metadata().partitioner.decorateKey(Int32Type.instance.decompose(key));
    }

    private static Token token(long token)
    {
        return new Murmur3Partitioner.LongToken(token);
    }

    private static DecoratedKey key(long token)
    {
        return new BufferDecoratedKey(token(token), ByteBufferUtil.EMPTY_BYTE_BUFFER);
    }

    /**
     * The version of a connection doesn't change the form.
     */
    private static SortedReadCommand roundTrip(SortedReadCommand command) throws IOException
    {
        byte[] bytes = serialize(ReadCommand.serializer, command, MessagingService.current_version);
        for (int version : VERSIONS)
        {
            assertThat(serialize(ReadCommand.serializer, command, version)).isEqualTo(bytes);
            assertThat(serialize(ReadCommand.serializer, ReadCommand.serializer.deserialize(new DataInputBuffer(bytes), version), version)).isEqualTo(bytes);
        }
        return (SortedReadCommand) ReadCommand.serializer.deserialize(new DataInputBuffer(bytes), MessagingService.current_version);
    }

    private static SortedReadResponse roundTrip(SortedReadResponse response, int version) throws IOException
    {
        return (SortedReadResponse) SortedReadResponse.serializer.deserialize(new DataInputBuffer(serialize(SortedReadResponse.serializer, response, version)), version);
    }

    private static <T> byte[] serialize(IVersionedSerializer<T> serializer, T value, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            serializer.serialize(value, out, version);
            assertThat(serializer.serializedSize(value, version)).isEqualTo(out.getLength());
            return out.toByteArray();
        }
    }
}
