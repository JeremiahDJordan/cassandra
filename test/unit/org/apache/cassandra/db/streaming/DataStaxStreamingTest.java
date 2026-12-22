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
import java.util.List;
import java.util.Set;
import java.util.UUID;

import com.google.common.collect.Iterables;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.FileUtils;
import org.apache.cassandra.io.compress.AdaptiveCompressor;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamReaderTest;
import org.apache.cassandra.streaming.StreamingDataOutputPlusFixed;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

public class DataStaxStreamingTest extends SAITester
{
    private StorageCompatibilityMode mode;
    private SSTableFormat<?, ?> format;
    private InetAddressAndPort peer;

    @Before
    public void setUpPeer() throws Exception
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        format = DatabaseDescriptor.getSelectedSSTableFormat();
        peer = InetAddressAndPort.getByName("127.0.0.2");
    }

    @After
    public void restoreSettings()
    {
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.evictFromMembership(peer));
        MessagingService.instance().versions.reset(peer);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.setSelectedSSTableFormat(format);
    }

    @Test
    public void testIndexedTableToDataStax50() throws Throwable
    {
        checkIndexedTable(StorageCompatibilityMode.HCD_2, "da", MessagingService.VERSION_DS_22);
    }

    @Test
    public void testIndexedTableToDataStax40() throws Throwable
    {
        checkIndexedTable(StorageCompatibilityMode.HCD_1, "cc", MessagingService.VERSION_DS_12);
    }

    private void checkIndexedTable(StorageCompatibilityMode mode, String version, int protocol) throws Throwable
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        useBti(version);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        execute("INSERT INTO %s (k, v) VALUES (1, 2)");
        flush();
        SSTableReader table = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        CassandraStreamHeader header = stream(table, protocol, false);
        assertThat(header.isEntireSSTable).isTrue();
        assertThat(header.version.toFormatAndVersionString()).isEqualTo("bti-" + version);
        assertThat(header.componentManifest.components()).anyMatch(c -> c.name.startsWith("SAI"));
    }

    @Test
    public void testAdaptiveChunksToDataStax50() throws Throwable
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_2);
        useBti("da");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compression = {'class': 'AdaptiveCompressor'}");
        execute("INSERT INTO %s (k, v) VALUES (1, 2)");
        flush();
        compact();
        SSTableReader table = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        assertThat(table.getCompressionMetadata().parameters.getSstableCompressor()).isInstanceOf(AdaptiveCompressor.class);
        CassandraStreamHeader header = stream(table, MessagingService.VERSION_DS_22, true);
        assertThat(header.isEntireSSTable).isFalse();
        assertThat(header.isCompressed()).isTrue();
        assertThat(header.compressionInfo.parameters()).isEqualTo(table.getCompressionMetadata().parameters);
    }

    @Test
    public void testBtiPartitionsToDataStax20() throws Throwable
    {
        SSTableReader table = btiTable();
        for (boolean unknown : new boolean[]{ false, true })
        {
            MessagingService.instance().versions.reset(peer);
            CassandraStreamHeader header = stream(table, MessagingService.VERSION_DS_20, unknown);
            assertThat(header.isEntireSSTable).isFalse();
            assertThat(header.version.toFormatAndVersionString()).isEqualTo("bti-da");
        }
    }

    @Test
    public void testWholeOnlyWithAgreedSchemaAndAaGroups() throws Throwable
    {
        useBti("da");
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (pk, v) VALUES (0, 0)");
        flush();
        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();

        setPeerSchema(Schema.instance.getVersion());
        assertThat(plannedFiles(sstable, null)).isGreaterThan(1);
        setPeerSchema(UUID.randomUUID());
        assertThat(plannedFiles(sstable, null)).isEqualTo(1);

        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        setPeerSchema(Schema.instance.getVersion());
        assertThat(plannedFiles(sstable, null)).isEqualTo(1);
    }

    @Test
    public void testWholeWithApacheGroups() throws Throwable
    {
        useBti("da");
        createTable("CREATE TABLE %s (pk int, ck int, st int static, s text, n bigint, PRIMARY KEY (pk, ck))");
        for (String column : new String[]{ "s", "n", "st" })
            createIndex("CREATE INDEX wide_" + column + " ON %s(" + column + ") USING 'sai'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        FileUtils.copySSTablesAndIndexes(cfs.getDirectories().getDirectoryForNewSSTables().toJavaIOFile(), "apache-aa/wide");
        cfs.loadNewSSTables();
        assertThat(cfs.getLiveSSTables()).hasSize(2);

        setPeerSchema(Schema.instance.getVersion());
        for (SSTableReader sstable : cfs.getLiveSSTables())
            assertThat(plannedFiles(sstable, null)).isGreaterThan(1);

        // the components of an index the table no longer has, which Apache didn't write
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        String name = "SAI+" + org.apache.cassandra.index.sai.disk.format.Version.current(KEYSPACE) + "+dropped+ColumnComplete.db";
        sstable.addComponents(Set.of(new Component(SSTableFormat.Components.Types.CUSTOM, name)));
        assertThat(plannedFiles(sstable, null)).isEqualTo(1);
    }

    private void setPeerSchema(UUID version)
    {
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_50);
        Gossiper.instance.initializeNodeUnsafe(peer, UUID.randomUUID(), MessagingService.VERSION_50, 1);
        Gossiper.instance.injectApplicationState(peer, ApplicationState.SCHEMA, StorageService.instance.valueFactory.schema(version));
    }

    @Test
    public void testWholeToApacheAcrossSchemaChange() throws Throwable
    {
        SSTableReader table = btiTable();
        setPeerSchema(Schema.instance.getVersion());
        assertThat(stream(table, MessagingService.VERSION_50, false).isEntireSSTable).isTrue();
    }

    @Test
    public void testLoaderAndUnknownPeerInHcd1() throws Throwable
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        useBti("cc");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        execute("INSERT INTO %s (k, v) VALUES (1, 2)");
        flush();
        SSTableReader table = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        assertThat(table.descriptor.version.toFormatAndVersionString()).isEqualTo("bti-cc");
        CassandraStreamHeader header = stream(table, MessagingService.VERSION_DS_12, true);
        assertThat(header.isEntireSSTable).isTrue();
        assertThat(header.componentManifest.components()).anyMatch(c -> c.name.startsWith("SAI"));
        assertLoaderStreamsEntire(table, MessagingService.VERSION_DS_12);
    }

    @Test
    public void testLoaderInHcd2() throws Throwable
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_2);
        SSTableReader table = bigTable("oa", false);
        assertLoaderStreamsEntire(table, MessagingService.VERSION_DS_20);
    }

    /** Before the handshake a sender in a DSE 6 mode plans no entire sstable: a node in the mode refuses big nb. */
    @Test
    public void testUnknownPeerInDse6Modes() throws Throwable
    {
        SSTableReader table = bigTable("nb", false);
        for (StorageCompatibilityMode dse6 : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(dse6);
            assertThat(plannedFiles(table, null)).isEqualTo(1);
        }
    }

    @Test
    public void testLoaderToApache50WithoutDigest() throws Throwable
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_5);
        SSTableReader table = bigTable("oa", false);
        table.unregisterComponents(Set.of(SSTableFormat.Components.DIGEST), getCurrentColumnFamilyStore().getTracker());
        assertLoaderStreamsEntire(table, MessagingService.VERSION_50);
    }

    @Test
    public void testLegacyIndexToApache40() throws Throwable
    {
        SSTableReader table = bigTable("nb", true);
        assertThat(stream(table, MessagingService.VERSION_40, false).isEntireSSTable).isTrue();
    }

    private SSTableReader bigTable(String version, boolean legacyIndex) throws Throwable
    {
        DatabaseDescriptor.setSelectedSSTableFormat(new BigFormat(null)
        {
            @Override
            public Version getLatestVersion()
            {
                return BigFormat.getInstance().getVersion(version);
            }
        });
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        if (legacyIndex)
            createIndex("CREATE INDEX ON %s(v) USING 'legacy_local_table'");
        execute("INSERT INTO %s (k, v) VALUES (1, 2)");
        flush();
        SSTableReader table = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        assertThat(table.descriptor.version.toFormatAndVersionString()).isEqualTo("big-" + version);
        return table;
    }

    private void assertLoaderStreamsEntire(SSTableReader table, int protocol) throws IOException
    {
        Token min = table.getPartitioner().getMinimumToken();
        List<Range<Token>> ranges = List.of(new Range<>(min, min));
        CassandraOutgoingFile.Receiver receiver = CassandraOutgoingFile.Receiver.forLoader(!table.metadata().indexes.isEmpty());
        CassandraOutgoingFile file = new CassandraOutgoingFile(StreamOperation.BULK_LOAD, table.ref(), table.getPositionsForRanges(ranges),
                                                               ranges, table.estimatedKeys(), receiver);
        assertThat(write(file, protocol, false).isEntireSSTable).isTrue();
    }

    @Test
    public void testUnknownOrConflictingVersions() throws Throwable
    {
        SSTableReader table = btiTable();
        assertThat(plannedFiles(table, null)).isEqualTo(1);
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_DSE_68);
        assertThat(plannedFiles(table, MessagingService.VERSION_DS_30)).isEqualTo(1);
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_30);
        assertThat(plannedFiles(table, MessagingService.VERSION_DSE_68)).isEqualTo(1);
        assertThat(plannedFiles(table, MessagingService.VERSION_DS_30)).isGreaterThan(1);
    }

    private int plannedFiles(SSTableReader table, Integer sessionVersion)
    {
        CassandraOutgoingFile file = plan(table, sessionVersion);
        try
        {
            return file.getNumFiles();
        }
        finally
        {
            file.finish();
        }
    }

    private SSTableReader btiTable() throws Throwable
    {
        useBti("da");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 2)");
        flush();
        return Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
    }

    private static void useBti(String version)
    {
        DatabaseDescriptor.setSelectedSSTableFormat(new BtiFormat(null)
        {
            @Override
            public Version getLatestVersion()
            {
                return BtiFormat.getInstance().getVersion(version);
            }
        });
    }

    private CassandraOutgoingFile plan(SSTableReader table, Integer sessionVersion)
    {
        Token min = table.getPartitioner().getMinimumToken();
        List<Range<Token>> ranges = List.of(new Range<>(min, min));
        return new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, table.ref(), table.getPositionsForRanges(ranges),
                                         ranges, table.estimatedKeys(), CassandraOutgoingFile.Receiver.of(peer, sessionVersion));
    }

    private CassandraStreamHeader stream(SSTableReader table, int protocol, boolean unknown) throws IOException
    {
        if (!unknown)
            MessagingService.instance().versions.set(peer, protocol);
        return write(plan(table, null), protocol, protocol == MessagingService.VERSION_50);
    }

    private CassandraStreamHeader write(CassandraOutgoingFile file, int protocol, boolean changeSchema) throws IOException
    {
        try (StreamingDataOutputPlusFixed out = PartitionStreamWriterTest.output())
        {
            if (changeSchema)
            {
                assertThat(file.getNumFiles()).isGreaterThan(1);
                // The summary already announced an entire SSTable. An unrelated DDL changes the schema version.
                Gossiper.instance.injectApplicationState(peer, ApplicationState.SCHEMA, StorageService.instance.valueFactory.schema(UUID.randomUUID()));
            }
            file.write(StreamReaderTest.setupStreamingSessionForTest(peer), out, protocol);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                CassandraStreamHeader header = CassandraStreamHeader.serializer.deserialize(in, protocol);
                assertThat(file.getNumFiles() > 1).isEqualTo(header.isEntireSSTable);
                if (header.isEntireSSTable || header.isCompressed())
                    assertThat((long) in.available()).isEqualTo(header.size());
                return header;
            }
        }
        finally
        {
            file.finish();
        }
    }
}
