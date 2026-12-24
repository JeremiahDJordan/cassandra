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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.FileUtils;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.KeyIterator;
import org.apache.cassandra.io.sstable.SSTableUtils;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.streaming.OutgoingStream;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamPlan;
import org.apache.cassandra.streaming.StreamReaderTest;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.messages.StreamMessageHeader;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.Throwables;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import ch.qos.logback.core.read.ListAppender;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Receiving entire SSTables in Apache compatibility modes.
 */
public class ApacheModeStreamingTest extends SAITester
{
    private StorageCompatibilityMode mode;
    private SSTableFormat<?, ?> format;

    @Before
    public void setUpFormat()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        format = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(SSTableUtils.btiFormat("da"));
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.setSelectedSSTableFormat(format);
    }

    @Test
    public void testModeReceivesWholeSSTablesWithApacheGroups() throws Throwable
    {
        receiveIndexedSSTables(false);
    }

    @Test
    public void testModeReceivesWholeAndPartitionStreamsWithApacheGroups() throws Throwable
    {
        receiveIndexedSSTables(true);
    }

    private void receiveIndexedSSTables(boolean mixed) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, st int static, s text, n bigint, PRIMARY KEY (pk, ck))");
        for (String column : new String[]{ "s", "n", "st" })
            createIndex("CREATE INDEX wide_" + column + " ON %s(" + column + ") USING 'sai'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        FileUtils.copySSTablesAndIndexes(cfs.getDirectories().getDirectoryForNewSSTables().toJavaIOFile(), "apache-aa/wide");
        cfs.loadNewSSTables();
        Set<SSTableReader> originals = cfs.getLiveSSTables();
        disableCompaction();

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_5);
        List<OutgoingStream> streams = new ArrayList<>();
        for (SSTableReader sstable : originals)
        {
            boolean entire = !mixed || streams.isEmpty();
            CassandraOutgoingFile.Receiver receiver = entire ? CassandraOutgoingFile.Receiver.ENTIRE : CassandraOutgoingFile.Receiver.PARTITIONS;
            CassandraOutgoingFile stream = outgoingFile(sstable, fullRange(sstable), receiver);
            assertThat(stream.computeShouldStreamEntireSSTables()).isEqualTo(entire);
            streams.add(stream);
        }
        new StreamPlan(StreamOperation.OTHER).transferStreams(FBUtilities.getBroadcastAddressAndPort(), streams).execute().get(1, TimeUnit.MINUTES);

        // the received sstables alone answer the query, with Apache's indexes
        Throwables.maybeFail(cfs.getTracker().dropSSTables(originals::contains, OperationType.UNKNOWN, null));
        assertThat(cfs.getLiveSSTables()).hasSize(2).doesNotContainAnyElementsOf(originals);
        assertThat(execute("SELECT pk, ck FROM %s WHERE s = 'w1'")).hasSize(100);
    }

    @Test
    public void testWholeSSTableWithoutDigest() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (pk, v) VALUES (1, 2)");
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader original = cfs.getLiveSSTables().iterator().next();
        // Apache Cassandra 5.0's sstableloader opens only the components it needs for upload.
        original.unregisterComponents(Set.of(SSTableFormat.Components.DIGEST), cfs.getTracker());
        assertThat(ComponentManifest.create(original).components()).doesNotContain(SSTableFormat.Components.DIGEST);

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_5);
        CassandraOutgoingFile whole = outgoingFile(original, fullRange(original), CassandraOutgoingFile.Receiver.ENTIRE);
        assertThat(whole.computeShouldStreamEntireSSTables()).isTrue();
        new StreamPlan(StreamOperation.OTHER).transferStreams(FBUtilities.getBroadcastAddressAndPort(), List.of(whole)).execute().get(1, TimeUnit.MINUTES);
        Throwables.maybeFail(cfs.getTracker().dropSSTables(original::equals, OperationType.UNKNOWN, null));
        assertRows(execute("SELECT v FROM %s WHERE pk = 1"), row(2));
    }

    @Test
    public void testCompressedManifestWithoutParameters() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int) WITH compression = {'class': 'LZ4Compressor'}");
        execute("INSERT INTO %s (pk, v) VALUES (1, 2)");
        flush();
        SSTableReader table = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        ComponentManifest manifest = ComponentManifest.create(table);
        assertThat(manifest.components()).contains(SSTableFormat.Components.COMPRESSION_INFO);
        CassandraStreamHeader header = CassandraStreamHeader.builder()
                                                            .withSSTableVersion(table.descriptor.version)
                                                            .withEstimatedKeys(table.estimatedKeys())
                                                            .withSections(Collections.emptyList())
                                                            .withSerializationHeader(table.header.toComponent())
                                                            .withComponentManifest(manifest)
                                                            .isEntireSSTable(true)
                                                            .withFirstKey(table.getFirst())
                                                            .withTableId(table.metadata().id)
                                                            .build();
        StreamSession session = StreamReaderTest.setupStreamingSessionForTest();
        StreamMessageHeader message = new StreamMessageHeader(table.metadata().id, session.peer, session.planId(), false, 0, 0, 0, null);
        CassandraEntireSSTableStreamReader reader = new CassandraEntireSSTableStreamReader(message, header, session);
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_5);
        try (DataInputBuffer empty = new DataInputBuffer(new byte[0]))
        {
            assertThatThrownBy(() -> reader.read(empty)).isInstanceOf(IOException.class)
                                                        .hasMessageContaining("[Stream #" + session.planId() + "]")
                                                        .hasMessageContaining(table.metadata().toString())
                                                        .hasMessageContaining("missing compression parameters");
        }
    }

    @Test
    public void testModeRefusesWholeSSTableApacheCantRead() throws Throwable
    {
        checkAdaptiveCompressionRefused(StorageCompatibilityMode.CASSANDRA_5);
    }

    @Test
    public void testApache60ModeRefusesWholeSSTableWithAdaptiveCompression() throws Throwable
    {
        checkAdaptiveCompressionRefused(StorageCompatibilityMode.CASSANDRA_6);
    }

    @Test
    public void testApache60ReceivesWholeSSTablesWithDictionaryCompression() throws Throwable
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_6);
        for (SSTableFormat<?, ?> selected : List.of(SSTableUtils.btiFormat("ea"), SSTableUtils.bigFormat("pa")))
        {
            DatabaseDescriptor.setSelectedSSTableFormat(selected);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int) WITH compression = {'class': 'ZstdDictionaryCompressor'}");
            execute("INSERT INTO %s (pk, v) VALUES (0, 0)");
            flush();
            compact();
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
            assertThat(sstable.descriptor.version).isEqualTo(selected.getLatestVersion());
            assertThat(sstable.getCompressionMetadata().parameters.isDictionaryCompressionEnabled()).isTrue();
            assertThat(CassandraOutgoingFile.Receiver.of(peer, MessagingService.VERSION_60).readsEntire(sstable, false)).isTrue();
            assertThat(CassandraOutgoingFile.Receiver.of(peer, MessagingService.VERSION_50).readsEntire(sstable, false)).isFalse();

            // The registered sender formats retain the JVM's startup mode. HCD_2 can read pa and ea
            // but sends their partitions. NONE sends both files whole to the same receiver.
            CassandraOutgoingFile stream = outgoingFile(sstable, fullRange(sstable), CassandraOutgoingFile.Receiver.ENTIRE);
            boolean entire = stream.computeShouldStreamEntireSSTables();
            new StreamPlan(StreamOperation.OTHER).transferStreams(FBUtilities.getBroadcastAddressAndPort(), Collections.singletonList(stream))
                                                 .execute().get(1, TimeUnit.MINUTES);
            assertThat(entire).as(selected.name()).isEqualTo(!mode.isBefore(6));
            assertThat(cfs.getLiveSSTables()).hasSize(2);
        }
    }

    private void checkAdaptiveCompressionRefused(StorageCompatibilityMode target) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int) WITH compression = {'class': 'AdaptiveCompressor'}");
        execute("INSERT INTO %s (pk, v) VALUES (0, 0)");
        // a flush writes with a fast compressor, a compaction with the table's
        flush();
        compact();
        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();

        DatabaseDescriptor.setStorageCompatibilityMode(target);
        CassandraOutgoingFile whole = outgoingFile(sstable, fullRange(sstable), CassandraOutgoingFile.Receiver.ENTIRE);
        assertThat(whole.computeShouldStreamEntireSSTables()).isTrue();
        assertThat(streamToSelfFailure(Collections.singletonList(whole)))
        .contains("storage_compatibility_mode " + target + " doesn't take from " + FBUtilities.getBroadcastAddressAndPort() + " a whole sstable Apache Cassandra " + target.major + ".0 can't read")
        .contains("compressor org.apache.cassandra.io.compress.AdaptiveCompressor");
    }

    /**
     * One session with an entire sstable first and a partial one last: the entire sstable's index groups are
     * validated, so an incomplete one fails the session.
     */
    @Test
    public void testEntireSSTableValidatedBeforePartialLastOne() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        String index = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        for (int pk = 0; pk < 10; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader first = cfs.getLiveSSTables().iterator().next();
        for (int pk = 10; pk < 20; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
        flush();
        SSTableReader second = null;
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            if (sstable != first)
            {
                second = sstable;
                break;
            }
        }
        assertThat(second).isNotNull();

        StorageAttachedIndex sai = (StorageAttachedIndex) cfs.indexManager.getIndexByName(index);
        IndexDescriptor.load(first, Collections.singleton(sai.getIndexContext()))
                       .perIndexComponents(sai.getIndexContext())
                       .get(IndexComponentType.COLUMN_COMPLETION_MARKER)
                       .file()
                       .delete();

        CassandraOutgoingFile whole = outgoingFile(first, fullRange(first), CassandraOutgoingFile.Receiver.ENTIRE);
        CassandraOutgoingFile partial = outgoingFile(second, halfRange(second), CassandraOutgoingFile.Receiver.ENTIRE);
        assertThat(whole.computeShouldStreamEntireSSTables()).isTrue();
        assertThat(partial.computeShouldStreamEntireSSTables()).isFalse();
        assertThat(streamToSelfFailure(Arrays.asList(whole, partial))).contains("Incomplete per-column index build");
    }

    @Test
    public void testModeRefusesWholeSSTableWithDataStaxSAIComponents() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, v) VALUES (0, 0)");
        flush();
        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        Version written = Version.current(KEYSPACE);

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_5);
        CassandraOutgoingFile whole = outgoingFile(sstable, fullRange(sstable), CassandraOutgoingFile.Receiver.ENTIRE);
        assertThat(whole.computeShouldStreamEntireSSTables()).isTrue();
        assertThat(streamToSelfFailure(Collections.singletonList(whole)))
        .contains("storage_compatibility_mode CASSANDRA_5 doesn't take from " + FBUtilities.getBroadcastAddressAndPort() + " a whole sstable Apache Cassandra 5.0 can't read")
        .contains("SAI component SAI+" + written + "+GroupMeta.db");
    }

    private static List<Range<Token>> fullRange(SSTableReader sstable)
    {
        Token minimum = sstable.getPartitioner().getMinimumToken();
        return Range.normalize(Collections.singletonList(new Range<>(minimum, minimum)));
    }

    private static List<Range<Token>> halfRange(SSTableReader sstable)
    {
        List<Token> tokens = new ArrayList<>();
        try (KeyIterator keys = sstable.keyIterator())
        {
            while (keys.hasNext())
                tokens.add(keys.next().getToken());
        }
        catch (Exception e)
        {
            throw new AssertionError(e);
        }
        Collections.sort(tokens);
        return Range.normalize(Collections.singletonList(new Range<>(sstable.getPartitioner().getMinimumToken(), tokens.get(tokens.size() / 2))));
    }

    private static CassandraOutgoingFile outgoingFile(SSTableReader sstable, List<Range<Token>> ranges, CassandraOutgoingFile.Receiver receiver)
    {
        return new CassandraOutgoingFile(StreamOperation.OTHER, sstable.ref(), sstable.getPositionsForRanges(ranges), ranges,
                                         sstable.estimatedKeysForRanges(ranges), receiver);
    }

    /**
     * Streams to this node a session that fails, and returns the stack traces logged by streaming.
     */
    private static String streamToSelfFailure(List<OutgoingStream> streams)
    {
        Logger logger = (Logger) LoggerFactory.getLogger("org.apache.cassandra.streaming");
        ListAppender<ILoggingEvent> logs = new ListAppender<>();
        logs.start();
        logger.addAppender(logs);
        try
        {
            assertThatThrownBy(() -> new StreamPlan(StreamOperation.OTHER).transferStreams(FBUtilities.getBroadcastAddressAndPort(), streams)
                                                                         .execute()
                                                                         .get(1, TimeUnit.MINUTES))
            .isInstanceOf(ExecutionException.class);
        }
        finally
        {
            logger.detachAppender(logs);
        }
        StringJoiner traces = new StringJoiner("\n");
        // streaming threads can still be logging: read the events under the appender's lock
        List<ILoggingEvent> events;
        synchronized (logs)
        {
            events = new ArrayList<>(logs.list);
        }
        for (ILoggingEvent event : events)
        {
            if (event.getThrowableProxy() != null)
                traces.add(ThrowableProxyUtil.asString(event.getThrowableProxy()));
        }
        return traces.toString();
    }
}
