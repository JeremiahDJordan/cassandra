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
package org.apache.cassandra.service.paxos;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.zip.CRC32C;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.UpdateBuilder;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.btree.BTree;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import static org.apache.cassandra.service.paxos.PaxosPartitionUpdateBlob.EMPTY_UPDATE_MESSAGING_VERSION;
import static org.apache.cassandra.service.paxos.PaxosPartitionUpdateBlob.VERSION_ABSENT;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class PaxosPartitionUpdateBlobTest extends CQLTester
{
    private static final int[] VERSIONS =
        MessagingService.Version.supportedVersions().stream().mapToInt(version -> version.value).toArray();
    private static final Ballot BALLOT = Ballot.atUnixMicrosWithLsb(1_700_000_000_000_000L, 42L, Ballot.Flag.LOCAL);
    private static final int KEY = 0x5EC2E7AB;
    private static final int OTHER_KEY = 0x0DD5EC2E;

    private TableMetadata metadata;
    private UUID cfId;
    private ByteBuffer rowKey;
    private ListAppender<ILoggingEvent> appender;
    private ch.qos.logback.classic.Logger rootLogger;

    @Before
    public void setUpTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        metadata = currentTableMetadata();
        cfId = metadata.id.asUUID();
        rowKey = ByteBufferUtil.bytes(KEY);

        appender = new ListAppender<>();
        appender.start();
        rootLogger = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        rootLogger.addAppender(appender);
    }

    @After
    public void detachAppender()
    {
        rootLogger.detachAppender(appender);
    }

    private PartitionUpdate update(int value)
    {
        return UpdateBuilder.create(metadata, KEY).newRow().add("v", value).build();
    }

    private PartitionUpdate emptyUpdate()
    {
        return PartitionUpdate.emptyUpdate(metadata, metadata.partitioner.decorateKey(rowKey));
    }

    private static void assertSameUpdate(PartitionUpdate expected, PartitionUpdate actual, int version)
    {
        Assert.assertEquals(PartitionUpdate.toBytes(expected, version), PartitionUpdate.toBytes(actual, version));
    }

    // every thread logs to the root logger: read the events under the appender's lock
    private List<ILoggingEvent> loggedEvents()
    {
        synchronized (appender)
        {
            return new ArrayList<>(appender.list);
        }
    }

    private List<ILoggingEvent> eventsAtOrAbove(Level level)
    {
        List<ILoggingEvent> result = new ArrayList<>();
        for (ILoggingEvent event : loggedEvents())
            if (event.getLevel().isGreaterOrEqual(level))
                result.add(event);
        return result;
    }

    private static void assertNoKey(String text, int... keys)
    {
        for (int key : keys)
        {
            String hex = ByteBufferUtil.bytesToHex(ByteBufferUtil.bytes(key));
            Assert.assertFalse(text, text.contains(hex) || text.contains(hex.toUpperCase()) || text.contains(Integer.toString(key)));
        }
    }

    private void assertNoKeyInLogs(int... keys)
    {
        for (ILoggingEvent event : loggedEvents())
            assertNoKey(event.getFormattedMessage(), keys);
    }

    private static void assertNoKeyInMessages(Throwable thrown, int... keys)
    {
        assertNoKey(String.valueOf(thrown.getMessage()), keys);
        if (thrown.getCause() != null)
            assertNoKeyInMessages(thrown.getCause(), keys);
        for (Throwable suppressed : thrown.getSuppressed())
            assertNoKeyInMessages(suppressed, keys);
    }

    private static void appendChain(StringBuilder text, Throwable thrown)
    {
        text.append(thrown).append('\n');
        if (thrown.getCause() != null)
            appendChain(text, thrown.getCause());
        for (Throwable suppressed : thrown.getSuppressed())
            appendChain(text, suppressed);
    }

    /**
     * Checks the decoder's log lines and the thrown exception, its causes and suppressed exceptions
     * for the patterns, with table ids masked so their digits cannot match.
     */
    private void assertNoneInLogsOrChain(Throwable thrown, String... patterns)
    {
        StringBuilder text = new StringBuilder();
        for (ILoggingEvent event : loggedEvents())
            if (event.getLoggerName().equals(PaxosPartitionUpdateBlob.class.getName()))
                text.append(event.getFormattedMessage()).append('\n');
        if (thrown != null)
            appendChain(text, thrown);
        String masked = text.toString().replaceAll("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", "<uuid>");
        for (String pattern : patterns)
            Assert.assertFalse(pattern + " in " + masked, Pattern.compile(pattern).matcher(masked).find());
    }

    @Test
    public void footerBlobIsReadableBySimulatedOldReader() throws Exception
    {
        // PartitionUpdate.fromBytes and PartitionUpdateSerializer.isEmpty are the readers of the
        // release before the footer. They take the messaging version from the version column and
        // ignore the bytes after the update.
        for (int version : VERSIONS)
        {
            PartitionUpdate update = update(7);
            ByteBuffer blob = PaxosPartitionUpdateBlob.encode(update, version, rowKey, cfId, BALLOT);
            assertSameUpdate(update, PartitionUpdate.fromBytes(blob.duplicate(), version), version);
            Assert.assertFalse(PartitionUpdate.PartitionUpdateSerializer.isEmpty(blob.duplicate(), rowKey, cfId, version));

            ByteBuffer emptyBlob = PaxosPartitionUpdateBlob.encode(emptyUpdate(), version, rowKey, cfId, BALLOT, false);
            Assert.assertTrue(PartitionUpdate.fromBytes(emptyBlob.duplicate(), version).isEmpty());
            Assert.assertTrue(PartitionUpdate.PartitionUpdateSerializer.isEmpty(emptyBlob.duplicate(), rowKey, cfId, version));
        }
    }

    @Test
    public void theEmptyEncodingIsNotReadableBySimulatedOldReader()
    {
        ByteBuffer blob = PaxosPartitionUpdateBlob.encode(emptyUpdate(), MessagingService.VERSION_60, rowKey, cfId, BALLOT, true);
        assertThatThrownBy(() -> PartitionUpdate.fromBytes(blob.duplicate(), MessagingService.VERSION_60))
        .isInstanceOf(RuntimeException.class);
    }

    @Test
    public void blobRoundTripsAtEveryVersionIgnoringTheColumnVersion()
    {
        PartitionUpdate update = update(7);
        for (int version : VERSIONS)
        {
            ByteBuffer blob = PaxosPartitionUpdateBlob.encode(update, version, rowKey, cfId, BALLOT);
            for (int columnVersion : new int[]{ VERSION_ABSENT, MessagingService.VERSION_40, MessagingService.current_version })
            {
                PaxosPartitionUpdateBlob.Decoded decoded = PaxosPartitionUpdateBlob.decode(blob, columnVersion, rowKey, cfId);
                assertSameUpdate(update, decoded.update, version);
                Assert.assertEquals(BALLOT, decoded.ballot);
            }
        }
        Assert.assertTrue(eventsAtOrAbove(Level.WARN).isEmpty());
    }

    @Test
    public void bytesMatchTheDocumentedLayout()
    {
        PartitionUpdate update = update(7);
        ByteBuffer blob = PaxosPartitionUpdateBlob.encode(update, MessagingService.current_version, rowKey, cfId, BALLOT);
        ByteBuffer legacy = PartitionUpdate.toBytes(update, MessagingService.current_version);
        int updateLength = legacy.remaining();
        int totalLength = blob.remaining();
        int start = blob.position();

        Assert.assertEquals(legacy, blob.duplicate().limit(start + updateLength));
        Assert.assertEquals(BALLOT.msb(), blob.getLong(start + updateLength));
        Assert.assertEquals(BALLOT.lsb(), blob.getLong(start + updateLength + 8));
        Assert.assertEquals(MessagingService.current_version, blob.get(start + updateLength + 16));
        Assert.assertEquals((2 << 28) | (totalLength >>> 4), blob.getInt(start + totalLength - 8));

        // The salt is the row key, then the table id as two little-endian longs; the ballot is not in it.
        ByteBuffer tableId = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN);
        tableId.putLong(cfId.getMostSignificantBits()).putLong(cfId.getLeastSignificantBits()).flip();
        CRC32C crc = new CRC32C();
        crc.update(rowKey.duplicate());
        crc.update(tableId);
        crc.update(blob.duplicate().limit(start + totalLength - 4));
        Assert.assertEquals((int) crc.getValue(), blob.getInt(start + totalLength - 4));
    }

    @Test
    public void footerSizeFollowsTheBytesWrittenAndTheBlobDecodesThroughTheFooter()
    {
        TableMetadata nullEpoch = metadata.unbuild().epoch(null).build();
        Row nullEpochRow = BTreeRow.create(Clustering.EMPTY, LivenessInfo.EMPTY, Row.Deletion.LIVE,
                                           BTree.singleton(new BufferCell(nullEpoch.getColumn(ByteBufferUtil.bytes("v")), 1L, Cell.NO_TTL,
                                                                          Cell.NO_DELETION_TIME, ByteBufferUtil.bytes(7), null)));
        PartitionUpdate[] updates = { update(0), update(7), update(Integer.MAX_VALUE), emptyUpdate(),
                                      PartitionUpdate.singleRowUpdate(nullEpoch, metadata.partitioner.decorateKey(rowKey), nullEpochRow) };

        for (PartitionUpdate update : updates)
        {
            for (int version : VERSIONS)
            {
                for (boolean permitEmpty : new boolean[]{ true, false })
                {
                    ByteBuffer blob = PaxosPartitionUpdateBlob.encode(update, version, rowKey, cfId, BALLOT, permitEmpty);
                    int start = blob.position();
                    int total = blob.remaining();
                    int footerWord = blob.getInt(start + total - 8);

                    Assert.assertEquals(2, footerWord >>> 28);
                    Assert.assertEquals(total >>> 4, footerWord & 0x0FFFFFFF);

                    // A ballot comes back only when the footer path accepted the size and the CRC;
                    // the raw fallback returns a null ballot.
                    PaxosPartitionUpdateBlob.Decoded decoded = PaxosPartitionUpdateBlob.decode(blob, VERSION_ABSENT, rowKey, cfId);
                    Assert.assertEquals(BALLOT, decoded.ballot);
                }
            }
        }
        Assert.assertTrue(eventsAtOrAbove(Level.WARN).isEmpty());
    }

    @Test
    public void emptySentinelDecodesToAnEmptyUpdate()
    {
        ByteBuffer blob = PaxosPartitionUpdateBlob.encode(emptyUpdate(), MessagingService.current_version, rowKey, cfId, BALLOT, true);
        PaxosPartitionUpdateBlob.Decoded decoded = PaxosPartitionUpdateBlob.decode(blob, VERSION_ABSENT, rowKey, cfId);
        Assert.assertTrue(decoded.update.isEmpty());
        Assert.assertEquals(rowKey, decoded.update.partitionKey().getKey());
        Assert.assertEquals(BALLOT, decoded.ballot);
        Assert.assertTrue(PaxosPartitionUpdateBlob.updateIsEmpty(blob, VERSION_ABSENT, rowKey, cfId));
        Assert.assertEquals(EMPTY_UPDATE_MESSAGING_VERSION, blob.get(blob.limit() - 9));
    }

    @Test
    public void anEmptyUpdateIsWrittenWithoutBytesAtTheCurrentVersionAndInFullBelowIt()
    {
        int[] withoutBytes = { MessagingService.VERSION_60, MessagingService.VERSION_DS_30 };
        int[] inFull = { MessagingService.VERSION_40, MessagingService.VERSION_50, MessagingService.VERSION_DS_10,
                         MessagingService.VERSION_DS_11, MessagingService.VERSION_DS_12, MessagingService.VERSION_DS_20,
                         MessagingService.VERSION_DS_22 };
        withStorageCompatibilityMode(StorageCompatibilityMode.NONE, () -> {
            for (int version : withoutBytes)
            {
                ByteBuffer blob = PaxosPartitionUpdateBlob.encode(emptyUpdate(), version, rowKey, cfId, BALLOT);
                Assert.assertEquals(EMPTY_UPDATE_MESSAGING_VERSION, blob.get(blob.limit() - 9));
                Assert.assertEquals(16 + 9, blob.remaining());
            }

            for (int version : inFull)
            {
                ByteBuffer full = PaxosPartitionUpdateBlob.encode(emptyUpdate(), version, rowKey, cfId, BALLOT);
                Assert.assertEquals(version, full.get(full.limit() - 9) & 0xFF);
                Assert.assertTrue(PartitionUpdate.fromBytes(full.duplicate(), version).isEmpty());
                PaxosPartitionUpdateBlob.Decoded decoded = PaxosPartitionUpdateBlob.decode(full, VERSION_ABSENT, rowKey, cfId);
                Assert.assertTrue(decoded.update.isEmpty());
                Assert.assertEquals(BALLOT, decoded.ballot);
            }
            return null;
        });
    }

    @Test
    public void legacyBlobDecodesAtItsColumnVersionWithoutABallot()
    {
        PartitionUpdate update = update(7);
        for (int version : VERSIONS)
        {
            ByteBuffer legacy = PartitionUpdate.toBytes(update, version);
            PaxosPartitionUpdateBlob.Decoded decoded = PaxosPartitionUpdateBlob.decode(legacy, version, rowKey, cfId);
            assertSameUpdate(update, decoded.update, version);
            Assert.assertNull(decoded.ballot);
        }
    }

    @Test
    public void legacyBlobDecodesWhenTheColumnVersionIsNewerOrAbsent()
    {
        PartitionUpdate update = update(7);
        ByteBuffer oldest = PartitionUpdate.toBytes(update, MessagingService.VERSION_40);

        for (int columnVersion : VERSIONS)
            if (columnVersion > MessagingService.VERSION_40)
                assertSameUpdate(update, PaxosPartitionUpdateBlob.decode(oldest, columnVersion, rowKey, cfId).update, MessagingService.VERSION_40);
        assertSameUpdate(update, PaxosPartitionUpdateBlob.decode(oldest, VERSION_ABSENT, rowKey, cfId).update, MessagingService.VERSION_40);
        Assert.assertTrue(eventsAtOrAbove(Level.WARN).isEmpty());
        Assert.assertTrue(eventsAtOrAbove(Level.DEBUG).stream().anyMatch(event -> event.getFormattedMessage().contains(cfId.toString())));
        assertNoKeyInLogs(KEY);
    }

    @Test
    public void aLegacyBlobIsNeverReadAboveItsColumnVersion()
    {
        ByteBuffer newest = PartitionUpdate.toBytes(update(7), MessagingService.current_version);

        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.decode(newest, MessagingService.VERSION_40, rowKey, cfId)).isInstanceOf(MarshalException.class);
        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.decode(newest, VERSION_ABSENT, rowKey, cfId)).isInstanceOf(MarshalException.class);
        // The DataStax 4.0 and 5.0 versions are numbered above VERSION_60 but have older formats.
        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.decode(newest, MessagingService.VERSION_DS_20, rowKey, cfId)).isInstanceOf(MarshalException.class);
        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.decode(newest, MessagingService.VERSION_DS_10, rowKey, cfId)).isInstanceOf(MarshalException.class);
    }

    @Test
    public void aFlippedByteInABlobFailsTheCrcAndLogsAtErrorWithoutTheKey()
    {
        ByteBuffer blob = PaxosPartitionUpdateBlob.encode(update(7), MessagingService.current_version, rowKey, cfId, BALLOT);
        byte[] bytes = ByteBufferUtil.getArray(blob);
        bytes[2] ^= (byte) 0xff;

        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.decode(ByteBuffer.wrap(bytes), VERSION_ABSENT, rowKey, cfId))
        .isInstanceOf(MarshalException.class)
        .satisfies(thrown -> assertNoKeyInMessages(thrown, KEY));

        List<ILoggingEvent> errors = eventsAtOrAbove(Level.ERROR);
        Assert.assertEquals(1, errors.size());
        Assert.assertTrue(errors.get(0).getFormattedMessage().contains(cfId.toString()));
        Assert.assertTrue(errors.get(0).getFormattedMessage().contains("footer CRC-32C mismatch"));
        assertNoKeyInLogs(KEY);
    }

    @Test
    public void aRawBlobWhoseFooterWindowHoldsKeyBytesWarnsWithoutThem()
    {
        // A 25-byte raw empty update: table id, key length 7, the key, the empty flag. The footer
        // word is 0x20000001 (format 2, size 1) and the stored CRC is 41 42 43 01.
        ByteBuffer key = ByteBuffer.wrap(new byte[]{ 0x20, 0x00, 0x00, 0x01, 0x41, 0x42, 0x43 });
        for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_50 })
        {
            for (boolean probe : new boolean[]{ false, true })
            {
                // A table per read, as the warning is rate limited per table.
                createTable("CREATE TABLE %s (k blob PRIMARY KEY, v int)");
                TableMetadata table = currentTableMetadata();
                UUID tableId = table.id.asUUID();
                ByteBuffer blob = PartitionUpdate.toBytes(PartitionUpdate.emptyUpdate(table, table.partitioner.decorateKey(key)), version);
                Assert.assertEquals(25, blob.remaining());

                if (probe)
                    Assert.assertTrue(PaxosPartitionUpdateBlob.updateIsEmpty(blob, version, key, tableId));
                else
                    Assert.assertTrue(PaxosPartitionUpdateBlob.decode(blob, version, key, tableId).update.isEmpty());
            }
        }

        List<ILoggingEvent> warnings = eventsAtOrAbove(Level.WARN);
        Assert.assertEquals(4, warnings.size());
        for (ILoggingEvent warning : warnings)
            Assert.assertTrue(warning.getFormattedMessage().contains("CRC-32C mismatch"));
        assertNoneInLogsOrChain(null, "(?i)414243", "ABC", "1094861569", "4276803");
    }

    @Test
    public void aTruncatedRawBlobWhoseFooterWordIsTheKeyFailsWithoutIt()
    {
        // Bytes 17 to 20 of the truncated update are the key, read as the footer word.
        ByteBuffer key = ByteBufferUtil.bytes(OTHER_KEY);
        PartitionUpdate update = UpdateBuilder.create(metadata, OTHER_KEY).newRow().add("v", 7).build();
        byte[] bytes = Arrays.copyOf(ByteBufferUtil.getArray(PartitionUpdate.toBytes(update, MessagingService.VERSION_40)), 25);
        ByteBuffer truncated = ByteBuffer.wrap(bytes);
        Assert.assertEquals(OTHER_KEY, truncated.getInt(17));

        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.decode(truncated, MessagingService.VERSION_40, key, cfId))
        .isInstanceOf(MarshalException.class)
        .satisfies(thrown -> assertNoneInLogsOrChain(thrown, "(?i)d5ec2e", "232123438"));

        List<ILoggingEvent> errors = eventsAtOrAbove(Level.ERROR);
        Assert.assertEquals(1, errors.size());
        Assert.assertTrue(errors.get(0).getFormattedMessage().contains(cfId.toString()));
        Assert.assertTrue(errors.get(0).getFormattedMessage().contains("quantized_size mismatch"));
    }

    @Test
    public void aRawBlobCutBeforeTheEndOfItsPartitionFailsLikeOtherDamagedBlobs()
    {
        // Without its end of partition marker the update runs out of bytes while its rows are read.
        byte[] bytes = ByteBufferUtil.getArray(PartitionUpdate.toBytes(update(7), MessagingService.VERSION_40));
        ByteBuffer truncated = ByteBuffer.wrap(Arrays.copyOf(bytes, bytes.length - 1));

        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.decode(truncated, MessagingService.VERSION_40, rowKey, cfId))
        .isInstanceOf(MarshalException.class)
        .satisfies(thrown -> {
            Assert.assertNull(thrown.getCause());
            Assert.assertEquals(0, thrown.getSuppressed().length);
        });

        List<ILoggingEvent> errors = eventsAtOrAbove(Level.ERROR);
        Assert.assertEquals(1, errors.size());
        String message = errors.get(0).getFormattedMessage();
        Assert.assertTrue(message, message.contains(cfId.toString()));
        Assert.assertTrue(message, message.contains("column_version=v" + MessagingService.VERSION_40));
        Assert.assertTrue(message, message.contains("v" + MessagingService.VERSION_40 + ": EOFException"));
    }

    @Test
    public void aRawBlobWithACorruptEpochFailsWithoutTheKey()
    {
        // A raw v14 empty update ends in epoch 5, key length 1, key 73 and the empty flag. With the
        // epoch byte at 0x85 the readers take 85 01 as the epoch and 73 as the key length.
        ByteBuffer key = ByteBufferUtil.bytes((byte) 73);
        for (boolean probe : new boolean[]{ false, true })
        {
            // A table per read, as the error is rate limited per table.
            createTable("CREATE TABLE %s (k tinyint PRIMARY KEY, v int)");
            TableMetadata table = currentTableMetadata().unbuild().epoch(Epoch.create(5)).build();
            UUID tableId = table.id.asUUID();
            byte[] bytes = ByteBufferUtil.getArray(PartitionUpdate.toBytes(PartitionUpdate.emptyUpdate(table, table.partitioner.decorateKey(key)),
                                                                           MessagingService.VERSION_60));
            Assert.assertArrayEquals(new byte[]{ 5, 1, 73, 1 }, Arrays.copyOfRange(bytes, 16, bytes.length));
            bytes[16] = (byte) 0x85;
            ByteBuffer blob = ByteBuffer.wrap(bytes);

            assertThatThrownBy(() -> {
                if (probe)
                    PaxosPartitionUpdateBlob.updateIsEmpty(blob, MessagingService.VERSION_60, key, tableId);
                else
                    PaxosPartitionUpdateBlob.decode(blob, MessagingService.VERSION_60, key, tableId);
            })
            .isInstanceOf(MarshalException.class)
            .satisfies(thrown -> assertNoneInLogsOrChain(thrown, "\\b73\\b", "(?i)0x49\\b"));
        }
        Assert.assertEquals(2, eventsAtOrAbove(Level.ERROR).size());
    }

    @Test
    public void serializedSizeMatchesSerializeWhenTheTableEpochIsNull() throws Exception
    {
        TableMetadata nullEpoch = metadata.unbuild().epoch(null).build();
        Assert.assertNull(nullEpoch.epoch);
        // UpdateBuilder resolves the current table metadata, so build the update directly.
        Row row = BTreeRow.create(Clustering.EMPTY, LivenessInfo.EMPTY, Row.Deletion.LIVE,
                                  BTree.singleton(new BufferCell(nullEpoch.getColumn(ByteBufferUtil.bytes("v")), 1L, Cell.NO_TTL,
                                                                 Cell.NO_DELETION_TIME, ByteBufferUtil.bytes(7), null)));
        PartitionUpdate update = PartitionUpdate.singleRowUpdate(nullEpoch, metadata.partitioner.decorateKey(rowKey), row);
        Assert.assertNull(update.metadata().epoch);
        Assert.assertTrue(MessagingService.current_version >= MessagingService.VERSION_60);

        for (int version : new int[]{ MessagingService.VERSION_60, MessagingService.current_version })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                PartitionUpdate.serializer.serialize(update, out, version);
                Assert.assertEquals(out.getLength(), PartitionUpdate.serializer.serializedSize(update, version));
            }
        }
    }

    @Test
    public void aDamagedBodyThatStillParsesIsRejected()
    {
        int version = MessagingService.current_version;
        PartitionUpdate update = update(7);
        ByteBuffer blob = PaxosPartitionUpdateBlob.encode(update, version, rowKey, cfId, BALLOT);
        int updateLength = PartitionUpdate.toBytes(update, version).remaining();
        byte[] bytes = ByteBufferUtil.getArray(blob);
        // The update ends with the four value bytes of v and one END_OF_PARTITION byte.
        bytes[updateLength - 2] ^= (byte) 0xff;

        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.decode(ByteBuffer.wrap(bytes), version, rowKey, cfId))
        .isInstanceOf(MarshalException.class);
    }

    @Test
    public void aLegacyBlobThatLooksLikeAFooterStillDecodesAsLegacy()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, b blob)");
        TableMetadata blobTable = currentTableMetadata();
        UUID blobTableId = blobTable.id.asUUID();
        int valueLength = 32;
        byte[] value = new byte[valueLength];
        Arrays.fill(value, (byte) 0x55);
        PartitionUpdate update = UpdateBuilder.create(blobTable, KEY).newRow().add("b", ByteBuffer.wrap(value)).build();

        byte[] bytes = ByteBufferUtil.getArray(PartitionUpdate.toBytes(update, MessagingService.VERSION_40));
        int length = bytes.length;
        // The update ends with the cell value and one END_OF_PARTITION byte. The footer window
        // [length - 9, length - 1) lies inside the value.
        for (int i = length - 1 - valueLength; i < length - 1; i++)
            Assert.assertEquals((byte) 0x55, bytes[i]);

        // Patch the footer word. The stored CRC is the last four bytes: three value bytes and the
        // END_OF_PARTITION byte. It does not match the computed CRC except by a 2^-32 accident.
        ByteBuffer blob = ByteBuffer.wrap(bytes);
        blob.putInt(length - 8, (2 << 28) | (length >>> 4));
        Assert.assertEquals(2, (blob.getInt(length - 8) >>> 28) & 0xF);
        Assert.assertEquals(length >>> 4, blob.getInt(length - 8) & 0x0FFFFFFF);
        Assert.assertEquals(length, blob.remaining());

        PaxosPartitionUpdateBlob.Decoded decoded =
            PaxosPartitionUpdateBlob.decode(blob, MessagingService.VERSION_40, rowKey, blobTableId);
        Assert.assertNull(decoded.ballot);
        Assert.assertEquals(blobTableId, decoded.update.metadata().id.asUUID());
        Assert.assertFalse(PaxosPartitionUpdateBlob.updateIsEmpty(blob, MessagingService.VERSION_40, rowKey, blobTableId));

        // Both decodes hit the CRC mismatch; the rate limit leaves one WARN line.
        List<ILoggingEvent> warnings = eventsAtOrAbove(Level.WARN);
        Assert.assertEquals(1, warnings.size());
        Assert.assertEquals(Level.WARN, warnings.get(0).getLevel());
        Assert.assertTrue(warnings.get(0).getFormattedMessage().contains(blobTableId.toString()));
        Assert.assertTrue(warnings.get(0).getFormattedMessage().contains("CRC-32C mismatch"));
        assertNoKeyInLogs(KEY);
    }

    @Test
    public void aRawBlobWithNoFooterShapeDecodesWithoutAWarning()
    {
        ByteBuffer raw = PartitionUpdate.toBytes(update(7), MessagingService.VERSION_40);
        PaxosPartitionUpdateBlob.Decoded decoded = PaxosPartitionUpdateBlob.decode(raw, MessagingService.VERSION_40, rowKey, cfId);
        Assert.assertNull(decoded.ballot);
        Assert.assertTrue(eventsAtOrAbove(Level.WARN).isEmpty());
    }

    @Test
    public void aValidBlobDecodesWithoutAWarning()
    {
        ByteBuffer blob = PaxosPartitionUpdateBlob.encode(update(7), MessagingService.current_version, rowKey, cfId, BALLOT);
        Assert.assertEquals(BALLOT, PaxosPartitionUpdateBlob.decode(blob, VERSION_ABSENT, rowKey, cfId).ballot);
        Assert.assertTrue(eventsAtOrAbove(Level.WARN).isEmpty());
    }

    @Test
    public void aBlobForAnotherKeyIsRejectedWithoutEitherKeyInTheMessageOrLogs()
    {
        PartitionUpdate update = update(7);
        ByteBuffer otherKey = ByteBufferUtil.bytes(OTHER_KEY);

        ByteBuffer blob = PaxosPartitionUpdateBlob.encode(update, MessagingService.current_version, rowKey, cfId, BALLOT);
        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.decode(blob, VERSION_ABSENT, otherKey, cfId))
        .isInstanceOf(MarshalException.class)
        .satisfies(thrown -> assertNoKeyInMessages(thrown, KEY, OTHER_KEY));

        ByteBuffer legacy = PartitionUpdate.toBytes(update, MessagingService.current_version);
        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.decode(legacy, MessagingService.current_version, otherKey, cfId))
        .isInstanceOf(MarshalException.class)
        .satisfies(thrown -> assertNoKeyInMessages(thrown, KEY, OTHER_KEY));

        Assert.assertFalse(eventsAtOrAbove(Level.ERROR).isEmpty());
        assertNoKeyInLogs(KEY, OTHER_KEY);
    }

    @Test
    public void aBlobForAnotherTableIsRejected()
    {
        PartitionUpdate update = update(7);
        UUID otherTable = UUID.randomUUID();

        ByteBuffer blob = PaxosPartitionUpdateBlob.encode(update, MessagingService.current_version, rowKey, cfId, BALLOT);
        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.decode(blob, VERSION_ABSENT, rowKey, otherTable)).isInstanceOf(MarshalException.class);

        ByteBuffer legacy = PartitionUpdate.toBytes(update, MessagingService.current_version);
        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.decode(legacy, MessagingService.current_version, rowKey, otherTable)).isInstanceOf(MarshalException.class);
    }

    @Test
    public void updateIsEmptyAgreesWithDecodeForCurrentAndLegacyBlobs()
    {
        for (int version : VERSIONS)
        {
            for (PartitionUpdate update : new PartitionUpdate[]{ emptyUpdate(), update(7) })
            {
                for (boolean permitEmptyEncoding : new boolean[]{ true, false })
                {
                    ByteBuffer blob = PaxosPartitionUpdateBlob.encode(update, version, rowKey, cfId, BALLOT, permitEmptyEncoding);
                    Assert.assertEquals(update.isEmpty(), PaxosPartitionUpdateBlob.updateIsEmpty(blob, VERSION_ABSENT, rowKey, cfId));
                }

                ByteBuffer legacy = PartitionUpdate.toBytes(update, version);
                Assert.assertEquals(update.isEmpty(), PaxosPartitionUpdateBlob.updateIsEmpty(legacy, version, rowKey, cfId));
                if (version == MessagingService.VERSION_40)
                    Assert.assertEquals(update.isEmpty(), PaxosPartitionUpdateBlob.updateIsEmpty(legacy, VERSION_ABSENT, rowKey, cfId));
            }
        }
    }

    @Test
    public void updateIsEmptyReadsALegacyBlobUnderANewerColumnVersionButNeverAnOlderOne()
    {
        ByteBuffer oldest = PartitionUpdate.toBytes(update(7), MessagingService.VERSION_40);
        Assert.assertFalse(PaxosPartitionUpdateBlob.updateIsEmpty(oldest, MessagingService.current_version, rowKey, cfId));

        ByteBuffer newest = PartitionUpdate.toBytes(emptyUpdate(), MessagingService.current_version);
        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.updateIsEmpty(newest, MessagingService.VERSION_40, rowKey, cfId)).isInstanceOf(MarshalException.class);
        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.updateIsEmpty(newest, MessagingService.VERSION_DS_20, rowKey, cfId)).isInstanceOf(MarshalException.class);
        assertThatThrownBy(() -> PaxosPartitionUpdateBlob.updateIsEmpty(newest, MessagingService.VERSION_DS_10, rowKey, cfId)).isInstanceOf(MarshalException.class);
    }

    @Test
    public void updateIsEmptyTreatsAnAbsentOrZeroLengthCellAsEmpty()
    {
        Assert.assertTrue(PaxosPartitionUpdateBlob.updateIsEmpty(null, VERSION_ABSENT, rowKey, cfId));
        Assert.assertTrue(PaxosPartitionUpdateBlob.updateIsEmpty(ByteBufferUtil.EMPTY_BYTE_BUFFER, VERSION_ABSENT, rowKey, cfId));
    }
}
