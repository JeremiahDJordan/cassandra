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

package org.apache.cassandra.nodes;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import com.google.common.collect.ImmutableMap;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseNode;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.msgpack.core.MessageBufferPacker;
import org.msgpack.core.MessagePack;
import org.msgpack.core.MessageUnpacker;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Truncation records written into the {@code nodes/local} files DSE 6.8 and 6.9 wrote: every other key keeps DSE's
 * bytes, a record is encoded as DSE encodes it, and the importer's reader of the file reads them back.
 */
public class DseTruncationRecordsTest extends CQLTester
{
    private static final UUID DSE_TRUNCATED_TABLE = UUID.fromString("467ee541-b828-11f1-9f9f-754297a7ef99");
    private static final TruncationRecord DSE_RECORD = new TruncationRecord(new CommitLogPosition(1790256233261L, 253237), 1790262194516L);

    private Path tempDir;
    private File originalMetadataDir;
    private StorageCompatibilityMode modeBefore;

    @Before
    public void setUp() throws Exception
    {
        tempDir = Files.createTempDirectory("dse-truncation-test");
        originalMetadataDir = DatabaseDescriptor.getMetadataDirectory();
        DatabaseDescriptor.setMetadataDirectory(new File(tempDir));
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setMetadataDirectory(originalMetadataDir);
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        new File(tempDir).deleteRecursive();
    }

    @Test
    public void testOtherKeysKeepDseBytes() throws Exception
    {
        UUID table = UUID.randomUUID();
        TruncationRecord record = new TruncationRecord(new CommitLogPosition(1796410856073L, 1000), 1796410916073L);
        for (Path fixture : Arrays.asList(DseFixtures.nodesLocal(DseVersion.DSE_6_8_65),
                                          DseFixtures.nodesLocal(DseVersion.DSE_6_9_26),
                                          DseFixtures.nodesLocalAfterTruncate(),
                                          DseFixtures.nodeDirectory(DseNode.DSE_6_8_66).resolve("nodes").resolve("local"),
                                          DseFixtures.nodeDirectory(DseNode.DSE_6_9_26).resolve("nodes").resolve("local")))
        {
            Path nodes = install(fixture);
            Map<String, ByteBuffer> before = entries(Files.readAllBytes(fixture));
            LocalInfo dse = CC4NodesFileReader.tryReadLocalInfo();
            assertThat(DseTruncationRecords.mirror(nodes, ImmutableMap.of(table, record))).isTrue();

            Map<String, ByteBuffer> after = entries(Files.readAllBytes(nodes.resolve("local")));
            assertThat(after.keySet()).as(fixture.toString()).containsExactlyElementsOf(before.keySet());
            for (String key : before.keySet())
            {
                if (!key.equals("truncated_at"))
                    assertThat(after.get(key)).as(fixture + " " + key).isEqualTo(before.get(key));
            }

            Map<UUID, TruncationRecord> records = new HashMap<>(dse.getTruncationRecords());
            records.put(table, record);
            assertThat(CC4NodesFileReader.tryReadLocalInfo()).as(fixture.toString()).isEqualTo(dse.setTruncationRecords(records));
            assertThat(nodes.toFile().list()).containsExactlyInAnyOrder("local", "peers");
        }
    }

    @Test
    public void testRecordEncodedAsDseEncodesIt() throws Exception
    {
        // the same node's file before and after DSE truncated a table
        assertThat(truncatedAt(DSE_RECORD)).isEqualTo(entries(Files.readAllBytes(DseFixtures.nodesLocalAfterTruncate())).get("truncated_at"));
        Path nodes = install(DseFixtures.nodesLocal(DseVersion.DSE_6_9_26));
        DseTruncationRecords.mirror(nodes, ImmutableMap.of(DSE_TRUNCATED_TABLE, DSE_RECORD));
        assertThat(entries(Files.readAllBytes(nodes.resolve("local"))).get("truncated_at")).isEqualTo(truncatedAt(DSE_RECORD));
    }

    // the truncated_at map of DSE_TRUNCATED_TABLE alone, encoded as by DSE
    private static ByteBuffer truncatedAt(TruncationRecord record) throws Exception
    {
        try (MessageBufferPacker packer = MessagePack.newDefaultBufferPacker())
        {
            packer.packMapHeader(1).packString(DSE_TRUNCATED_TABLE.toString()).packArrayHeader(3)
                  .packLong(record.truncatedAt).packLong(record.position.segmentId).packInt(record.position.position);
            return ByteBuffer.wrap(packer.toByteArray());
        }
    }

    @Test
    public void testLaterTruncationWins() throws Exception
    {
        Path nodes = install(DseFixtures.nodesLocalAfterTruncate());
        byte[] dseBytes = Files.readAllBytes(nodes.resolve("local"));
        TruncationRecord earlier = new TruncationRecord(new CommitLogPosition(1790256233261L, 1), DSE_RECORD.truncatedAt - 1);
        TruncationRecord later = new TruncationRecord(new CommitLogPosition(1790262194000L, 2), DSE_RECORD.truncatedAt + 1);

        // DSE's record is kept, and a file that doesn't change isn't written
        assertThat(DseTruncationRecords.mirror(nodes, ImmutableMap.of(DSE_TRUNCATED_TABLE, earlier))).isFalse();
        assertThat(DseTruncationRecords.mirror(nodes, ImmutableMap.of(DSE_TRUNCATED_TABLE, DSE_RECORD))).isFalse();
        assertThat(DseTruncationRecords.mirror(nodes, Collections.emptyMap())).isFalse();
        assertThat(Files.readAllBytes(nodes.resolve("local"))).isEqualTo(dseBytes);

        // at the same time, the later position wins
        CommitLogPosition dsePosition = DSE_RECORD.position;
        TruncationRecord sameTimeEarlier = new TruncationRecord(new CommitLogPosition(dsePosition.segmentId, dsePosition.position - 1),
                                                                DSE_RECORD.truncatedAt);
        TruncationRecord sameTimeLater = new TruncationRecord(new CommitLogPosition(dsePosition.segmentId, dsePosition.position + 1),
                                                              DSE_RECORD.truncatedAt);
        assertThat(DseTruncationRecords.mirror(nodes, ImmutableMap.of(DSE_TRUNCATED_TABLE, sameTimeEarlier))).isFalse();
        assertThat(DseTruncationRecords.mirror(nodes, ImmutableMap.of(DSE_TRUNCATED_TABLE, sameTimeLater))).isTrue();
        assertThat(CC4NodesFileReader.tryReadLocalInfo().getTruncationRecords()).isEqualTo(ImmutableMap.of(DSE_TRUNCATED_TABLE, sameTimeLater));

        UUID other = UUID.randomUUID();
        Map<UUID, TruncationRecord> records = new LinkedHashMap<>();
        records.put(DSE_TRUNCATED_TABLE, later);
        records.put(other, earlier);
        assertThat(DseTruncationRecords.mirror(nodes, records)).isTrue();
        assertThat(CC4NodesFileReader.tryReadLocalInfo().getTruncationRecords())
        .isEqualTo(ImmutableMap.of(DSE_TRUNCATED_TABLE, later, other, earlier));
    }

    @Test
    public void testInterruptedDseWrite() throws Exception
    {
        // DSE stopped after deleting local, before moving local.txn over it
        Path nodes = install(DseFixtures.nodesLocalAfterTruncate());
        Files.createLink(nodes.resolve("local.old"), nodes.resolve("local"));
        Files.write(nodes.resolve("local.txn"), new byte[]{ (byte) 0xde, 0 });
        Files.delete(nodes.resolve("local"));

        UUID table = UUID.randomUUID();
        TruncationRecord record = new TruncationRecord(CommitLogPosition.NONE, 1796410916073L);
        assertThat(DseTruncationRecords.mirror(nodes, ImmutableMap.of(table, record))).isTrue();
        assertThat(CC4NodesFileReader.tryReadLocalInfo().getTruncationRecords()).isEqualTo(ImmutableMap.of(DSE_TRUNCATED_TABLE, DSE_RECORD, table, record));
        assertThat(nodes.toFile().list()).containsExactlyInAnyOrder("local", "peers");
    }

    @Test
    public void testOnlyInDseModes() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        TableId id = currentTableMetadata().id;
        try
        {
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9,
                                                                                 StorageCompatibilityMode.HCD_1, StorageCompatibilityMode.UPGRADING,
                                                                                 StorageCompatibilityMode.NONE })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                Path nodes = install(DseFixtures.nodesLocal(DseVersion.DSE_6_8_65));
                long truncatedAt = System.currentTimeMillis();
                SystemKeyspace.saveTruncationRecord(id, truncatedAt, new CommitLogPosition(17, 42));

                Map<UUID, TruncationRecord> mirrored = CC4NodesFileReader.tryReadLocalInfo().getTruncationRecords();
                if (mode.isDse())
                    assertThat(mirrored).as(mode.name()).containsEntry(id.asUUID(), new TruncationRecord(new CommitLogPosition(17, 42), truncatedAt));
                else
                    assertThat(mirrored).as(mode.name()).isEmpty();
            }

            // no nodes/local
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            new File(tempDir.resolve("nodes")).deleteRecursive();
            SystemKeyspace.saveTruncationRecord(id, System.currentTimeMillis(), CommitLogPosition.NONE);
            assertThat(tempDir.resolve("nodes")).doesNotExist();
        }
        finally
        {
            SystemKeyspace.removeTruncationRecord(id);
        }
    }

    private Path install(Path local) throws Exception
    {
        Path nodes = Files.createDirectories(tempDir.resolve("nodes"));
        Files.copy(local, nodes.resolve("local"), StandardCopyOption.REPLACE_EXISTING);
        Files.copy(DseFixtures.nodesPeersEmpty(), nodes.resolve("peers"), StandardCopyOption.REPLACE_EXISTING);
        return nodes;
    }

    /**
     * The keys of the msgpack map in {@code file}, in their order, each with the bytes of its value.
     */
    private static Map<String, ByteBuffer> entries(byte[] file) throws Exception
    {
        Map<String, ByteBuffer> entries = new LinkedHashMap<>();
        try (MessageUnpacker unpacker = MessagePack.newDefaultUnpacker(file))
        {
            int size = unpacker.unpackMapHeader();
            for (int i = 0; i < size; i++)
            {
                String key = unpacker.unpackString();
                int start = (int) unpacker.getTotalReadBytes();
                unpacker.skipValue();
                entries.put(key, ByteBuffer.wrap(file, start, (int) unpacker.getTotalReadBytes() - start).slice());
            }
            assertThat(unpacker.hasNext()).isFalse();
        }
        return entries;
    }
}
