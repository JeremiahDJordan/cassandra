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

package org.apache.cassandra.distributed.test;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseNode;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.metadata.MetadataComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.sstable.metadata.ValidationMetadata;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node in storage_compatibility_mode DSE_6_8 writes sstables DSE reads (bti bb, numeric generations, deletion times
 * capped at 2038), stores batches and Paxos state at messaging version 12 and its commit log and hints at 11, and
 * doesn't start with settings that would write what DSE can't read; a node in UPGRADING writes bti da sstables with
 * UUID generations, and stores batches and Paxos state, its commit log and hints at a later messaging version. A node in
 * DSE_5_1 writes big me sstables, of the same components as DSE 5.1.51 writes for the same rows, and stores at 11.
 */
public class DseModeSSTablesTest extends TestBaseImpl
{
    @Test
    public void testWrites() throws Throwable
    {
        try (Cluster cluster = Cluster.build(1).withConfig(config -> config.set("storage_compatibility_mode", "DSE_6_8")).start())
        {
            IInvokableInstance node = cluster.get(1);
            writeAndCompact(node);
            assertThat(sstables(node)).containsExactly("bb numeric");
            assertThat(storage(node)).containsExactly(MessagingService.VERSION_40, CommitLogDescriptor.VERSION_30, 1);

            node.shutdown().get();
            node.config().set("paxos_variant", "v2");
            assertThatThrownBy(node::startup).hasMessageContaining("storage_compatibility_mode DSE_6_8 doesn't allow settings")
                                             .hasMessageContaining("paxos_variant: v2");
        }

        try (Cluster cluster = Cluster.build(1).withConfig(config -> config.set("storage_compatibility_mode", "UPGRADING")).start())
        {
            IInvokableInstance node = cluster.get(1);
            writeAndCompact(node);
            assertThat(sstables(node)).containsExactly("da uuid");
            assertThat(storage(node)).doesNotContain(MessagingService.VERSION_40, CommitLogDescriptor.VERSION_40, CommitLogDescriptor.VERSION_30);
        }
    }

    @Test
    public void testDse51Writes() throws Throwable
    {
        // one data directory, as DSE's single sstable
        try (Cluster cluster = Cluster.build(1).withDataDirCount(1).withConfig(config -> config.set("storage_compatibility_mode", "DSE_5_1")
                                                                           .set("sstable", Map.of("selected_format", "big"))
                                                                           // DSE 5.1's default
                                                                           .set("column_index_size", "64KiB")).start())
        {
            IInvokableInstance node = cluster.get(1);
            writeAndCompact(node);
            assertThat(sstables(node)).containsExactly("me numeric");
            assertThat(storage(node)).containsExactly(MessagingService.VERSION_3014, CommitLogDescriptor.VERSION_30, 1);
            assertSameComponentsAsDse51(node);

            node.shutdown().get();
            node.config().set("sstable", Map.of("selected_format", "bti"));
            assertThatThrownBy(node::startup).hasMessageContaining("Selected sstable format 'bti' is not available when in storage compatibility mode 'DSE_5_1'");
        }
    }

    /**
     * In DSE_5_1 an index table's sstable has the indexed column's type as partition key type, as DSE 5.1 checks, and
     * the node reads it again after a restart.
     */
    @Test
    public void testDse51IndexOnMapKeys() throws Throwable
    {
        try (Cluster cluster = Cluster.build(1).withConfig(config -> config.set("storage_compatibility_mode", "DSE_5_1")
                                                                           .set("sstable", Map.of("selected_format", "big"))).start())
        {
            IInvokableInstance node = cluster.get(1);
            node.schemaChangeInternal("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            node.schemaChangeInternal("CREATE TABLE ks.t (k int PRIMARY KEY, m map<text, int>)");
            node.schemaChangeInternal("CREATE INDEX t_m ON ks.t (keys(m)) USING 'legacy_local_table'");
            node.executeInternal("INSERT INTO ks.t (k, m) VALUES (1, {'a': 1})");
            node.flush("ks");
            assertThat(node.callOnInstance(() -> {
                ColumnFamilyStore index = Keyspace.open("ks").getColumnFamilyStore("t").indexManager.getIndexByName("t_m").getBackingTable().get();
                Descriptor descriptor = index.getLiveSSTables().iterator().next().descriptor;
                try
                {
                    MetadataComponent header = descriptor.getMetadataSerializer().deserialize(descriptor, EnumSet.of(MetadataType.HEADER)).get(MetadataType.HEADER);
                    return ((SerializationHeader.Component) header).getKeyType().toString();
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            })).isEqualTo("org.apache.cassandra.db.marshal.MapType(org.apache.cassandra.db.marshal.UTF8Type,org.apache.cassandra.db.marshal.Int32Type)");

            node.shutdown().get();
            node.startup();
            assertRows(node.executeInternal("SELECT k FROM ks.t WHERE m CONTAINS KEY 'a'"), row(1));
        }
    }

    /**
     * Writes the rows of {@code ks.me} of the DSE 5.1.51 fixture as DSE did and compares the flushed sstable with DSE's:
     * the index, summary and bloom filter byte for byte, the chunks and length of the compression info, the length and
     * rows of the uncompressed data, and the serialization header and statistics but the compression ratio, the minimum
     * local deletion time and tombstone drop times, the commit log intervals and the originating host. Local deletion
     * times are the seconds the writes were made in.
     */
    private static void assertSameComponentsAsDse51(IInvokableInstance node) throws IOException
    {
        node.schemaChangeInternal("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        node.schemaChangeInternal("CREATE TYPE ks.addr (street text, zip int)");
        node.schemaChangeInternal("CREATE TABLE ks.me (k int, c int, v text, st set<int>, m map<int, text>, u frozen<addr>, s int static, " +
                                  "PRIMARY KEY (k, c)) WITH ID = 5a1e0000-0000-4000-8000-000000000051 AND " +
                                  "compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 64}");
        for (int i = 1; i <= 20; i++)
        {
            node.executeInternal("INSERT INTO ks.me (k, s) VALUES (?, ?) USING TIMESTAMP ?", i, 7 * i, 1000L + i);
            for (int c = 1; c <= 50; c++)
                node.executeInternal("INSERT INTO ks.me (k, c, v, st, m, u) VALUES (?, ?, ?, {" + c + ", " + (c + 1) + "}, {" + c + ": 'm" + c + "'}, " +
                                     "{street: 'S" + c + "', zip: " + c + "}) USING TIMESTAMP ?", i, c, "value " + i + ' ' + c, 100000L + i * 100 + c);
        }
        node.flush("ks");

        Path dse = DseFixtures.nodeKeyspaceDirectory(DseNode.DSE_5_1_51, "ks").resolve("me-5a1e0000000040008000000000000051").resolve("me-1-big-Data.db");
        String ours = node.callOnInstance(() -> Keyspace.open("ks").getColumnFamilyStore("me").getLiveSSTables().iterator().next().getFilename());
        for (String component : new String[]{ "Index.db", "Summary.db", "Filter.db" })
            assertThat(Files.readAllBytes(sibling(Paths.get(ours), component))).as(component).isEqualTo(Files.readAllBytes(sibling(dse, component)));
        assertThat(new HashSet<>(Files.readAllLines(sibling(Paths.get(ours), "TOC.txt")))).isEqualTo(new HashSet<>(Files.readAllLines(sibling(dse, "TOC.txt"))));
        assertThat(compressionInfo(sibling(Paths.get(ours), "CompressionInfo.db"))).isEqualTo(compressionInfo(sibling(dse, "CompressionInfo.db")));

        String dseFile = dse.toAbsolutePath().toString();
        assertThat(node.callOnInstance(() -> data(ours))).isEqualTo(node.callOnInstance(() -> data(dseFile)));
        assertThat(node.callOnInstance(() -> statistics(ours))).isEqualTo(node.callOnInstance(() -> statistics(dseFile)));
    }

    private static Path sibling(Path data, String component)
    {
        return data.resolveSibling(data.getFileName().toString().replace("Data.db", component));
    }

    // the compressor, chunk length, data length and chunk count of a compression info file without the maximum
    // compressed length, and the number of chunk offsets that follow
    private static List<Object> compressionInfo(Path file) throws IOException
    {
        byte[] bytes = Files.readAllBytes(file);
        try (DataInputStream in = new DataInputStream(new java.io.ByteArrayInputStream(bytes)))
        {
            List<Object> info = new ArrayList<>(Arrays.asList(in.readUTF(), in.readInt(), in.readInt(), in.readLong()));
            int chunks = in.readInt();
            info.add(chunks);
            info.add(in.available() / 8);
            return info;
        }
    }

    private static List<String> data(String dataFile)
    {
        ColumnFamilyStore cfs = Keyspace.open("ks").getColumnFamilyStore("me");
        SSTableReader sstable = SSTableReader.openNoValidation(null, Descriptor.fromFile(new File(dataFile)), cfs.metadata);
        List<String> data = new ArrayList<>();
        data.add("length " + sstable.uncompressedLength());
        try (ISSTableScanner scanner = sstable.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    data.add(partition.partitionKey() + " " + partition.partitionLevelDeletion() + " " + partition.staticRow().toString(cfs.metadata(), true));
                    while (partition.hasNext())
                        data.add(partition.next().toString(cfs.metadata(), true));
                }
            }
        }
        finally
        {
            sstable.selfRef().release();
        }
        return data.stream().map(line -> line.replaceAll("localDeletion=\\d+", "localDeletion")).collect(Collectors.toList());
    }

    private static List<String> statistics(String dataFile)
    {
        Descriptor descriptor = Descriptor.fromFile(new File(dataFile));
        Map<MetadataType, MetadataComponent> components;
        try
        {
            components = descriptor.getMetadataSerializer().deserialize(descriptor, EnumSet.allOf(MetadataType.class));
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        SerializationHeader.Component header = (SerializationHeader.Component) components.get(MetadataType.HEADER);
        StatsMetadata stats = (StatsMetadata) components.get(MetadataType.STATS);
        ValidationMetadata validation = (ValidationMetadata) components.get(MetadataType.VALIDATION);
        return Arrays.asList(validation.partitioner, String.valueOf(validation.bloomFilterFPChance),
                             header.getKeyType().toString(), header.getClusteringTypes().toString(),
                             header.getStaticColumns().toString(), header.getRegularColumns().toString(),
                             Arrays.toString(stats.estimatedPartitionSize.getBuckets(false)),
                             Arrays.toString(stats.estimatedCellPerPartitionCount.getBuckets(false)),
                             String.valueOf(stats.minTimestamp), String.valueOf(stats.maxTimestamp),
                             String.valueOf(stats.maxLocalDeletionTime),
                             String.valueOf(stats.minTTL), String.valueOf(stats.maxTTL), String.valueOf(stats.sstableLevel),
                             String.valueOf(stats.hasLegacyCounterShards), String.valueOf(stats.repairedAt),
                             String.valueOf(stats.totalColumnsSet), String.valueOf(stats.totalRows));
    }

    private static void writeAndCompact(IInvokableInstance node)
    {
        node.schemaChangeInternal(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
        node.schemaChangeInternal(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
        for (int i = 0; i < 2; i++)
        {
            node.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), i, i);
            node.flush(KEYSPACE);
        }
        node.forceCompact(KEYSPACE, "tbl");
    }

    private static List<String> sstables(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> {
            return Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").getLiveSSTables().stream()
                           .map(SSTableReader::getDescriptor)
                           .map(d -> d.version.version + (d.id instanceof SequenceBasedSSTableId ? " numeric" : " uuid"))
                           .collect(Collectors.toList());
        });
    }

    // the storage messaging version, the commit log version and whether deletion times are capped at 2038
    private static List<Integer> storage(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> List.of(StorageCompatibilityMode.current().storageMessagingVersion(),
                                                     CommitLogDescriptor.currentStorageVersion(),
                                                     CellData.getVersionedMaxDeletiontionTime() == CellData.MAX_DELETION_TIME_2038_LEGACY_CAP ? 1 : 0));
    }
}
