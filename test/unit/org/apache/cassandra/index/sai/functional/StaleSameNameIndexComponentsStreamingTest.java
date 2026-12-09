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

package org.apache.cassandra.index.sai.functional;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.Tracker;
import org.apache.cassandra.db.streaming.CassandraOutgoingFile;
import org.apache.cassandra.db.streaming.CassandraStreamReceiver;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexBuilder;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexDefinitionDigest;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.KeyIterator;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamPlan;
import org.apache.cassandra.streaming.StreamState;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * SSTables streamed while an index is dropped and created again with the same name. The node streams half of an SSTable
 * of the table to itself, or the whole SSTable with its index components.
 */
public class StaleSameNameIndexComponentsStreamingTest extends SAITester
{
    private static final String SCHEMA = "CREATE TABLE %s (pk int PRIMARY KEY, t text, a ascii, o int)";
    private static final String INDEX = "stale_idx";

    // the tracker whose addition of streamed SSTables the adding pause holds
    private static volatile Tracker addingTo;

    private static final List<Throwable> validationFailures = new ArrayList<>();

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @After
    public void resetInjections()
    {
        Injections.deleteAll();
        Injections.Hold.releaseAll();
        addingTo = null;
        synchronized (validationFailures)
        {
            validationFailures.clear();
        }
    }

    // called by Byteman
    public static void validationFailed(Throwable failure)
    {
        synchronized (validationFailures)
        {
            validationFailures.add(failure);
        }
    }

    // called by Byteman
    public static boolean isStreamAdding(Tracker tracker, OperationType operationType)
    {
        return tracker == addingTo && operationType == OperationType.STREAM;
    }

    /**
     * A stream written for the stale index is about to add its SSTable when the table has no index of that name; the
     * new index of the same name is created before the SSTable is added, and its initial build runs once it is: the new
     * index doesn't use the stale files, and builds the SSTable.
     */
    @Test
    public void testStreamAddingBeforeCreate() throws Throwable
    {
        ColumnFamilyStore cfs = createTableWithStaleIndex();
        Injections.Hold streamHold = Injections.newHold("stream")
                                               .add(InvokePointBuilder.newInvokePoint()
                                                                      .onClass(CassandraStreamReceiver.class)
                                                                      .onMethod("finished")
                                                                      .atEntry())
                                               .build();
        Injections.inject(streamHold);
        Future<StreamState> stream = streamHalfToSelf(cfs);
        try
        {
            streamHold.awaitHeld();
            dropIndex("DROP INDEX %s." + INDEX);
            addingTo = cfs.getTracker();
            String condition = StaleSameNameIndexComponentsStreamingTest.class.getName() + ".isStreamAdding($0, $2)";
            Injections.Hold addingHold = Injections.newHold("adding")
                                                   .add(InvokePointBuilder.newInvokePoint()
                                                                          .onClass(Tracker.class)
                                                                          .onMethod("addSSTablesInternal")
                                                                          .atInvoke("setupOnline"))
                                                   .withLastActionBuilder(action -> action.conditions().when(condition))
                                                   .build();
            Injections.inject(addingHold);
            streamHold.release();
            addingHold.awaitHeld();
            createIndexAsync("CREATE INDEX " + INDEX + " ON %s(a) USING 'sai'");
            // the initial build selects the live SSTables once the stream has added its SSTable
            addingHold.release();
            stream.get(60, TimeUnit.SECONDS);
            assertThat(cfs.getLiveSSTables()).hasSize(2);
            waitForTableIndexesQueryable();
        }
        finally
        {
            Injections.deleteAll();
            Injections.Hold.releaseAll();
        }
        assertThat(cfs.indexManager.isIndexQueryable(INDEX)).isTrue();
        assertIndexCoversLiveSSTables(cfs);
    }

    /**
     * The completion marker of the per-index components of a streamed SSTable carries the definition of its index.
     */
    @Test
    public void testCompletionMarkerOfStreamedSSTable() throws Throwable
    {
        ColumnFamilyStore cfs = createTableWithStaleIndex();
        streamHalfToSelf(cfs).get(60, TimeUnit.SECONDS);
        assertThat(cfs.getLiveSSTables()).hasSize(2);
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            for (IndexMetadata index : cfs.metadata().indexes)
            {
                File marker = completionMarker(cfs, sstable, index);
                assertThat(Files.readAllBytes(marker.toPath())).isEqualTo(IndexDefinitionDigest.markerContent(index));
            }
        }
    }

    /**
     * An entire-SSTable stream carries the components of the indexes, whose completion markers hold their definitions:
     * the received SSTable uses them, without a build.
     */
    @Test
    public void testEntireSSTableStreamOfSameDefinition() throws Throwable
    {
        ColumnFamilyStore cfs = createTableWithStaleIndex();
        Injections.Counter builds = countBuilds();
        streamEntireSSTableToSelf(cfs).get(60, TimeUnit.SECONDS);
        assertThat(builds.get()).isZero();

        assertThat(cfs.getLiveSSTables()).hasSize(2);
        Set<SSTableReader> indexed = getIndexContext(INDEX).getView().getIndexes().stream().map(SSTableIndex::getSSTable).collect(Collectors.toSet());
        assertThat(indexed).containsExactlyInAnyOrderElementsOf(cfs.getLiveSSTables());
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            for (IndexMetadata index : cfs.metadata().indexes)
                assertThat(Files.readAllBytes(completionMarker(cfs, sstable, index).toPath())).isEqualTo(IndexDefinitionDigest.markerContent(index));
        }
        assertThat(execute("SELECT pk FROM %s WHERE t = 't3'")).hasSize(1);
    }

    /**
     * An entire-SSTable stream carrying the components of the stale index is received across DROP INDEX and CREATE
     * INDEX of the same name on another column: the new index doesn't use them, and the stream fails. A new stream
     * carries the components of the new index.
     */
    @Test
    public void testEntireSSTableStreamReceivedAcrossDropAndCreate() throws Throwable
    {
        ColumnFamilyStore cfs = createTableWithStaleIndex();
        Injections.Hold streamHold = Injections.newHold("stream")
                                               .add(InvokePointBuilder.newInvokePoint()
                                                                      .onClass(CassandraStreamReceiver.class)
                                                                      .onMethod("finished")
                                                                      .atEntry())
                                               .build();
        Injections.inject(streamHold);
        Injections.inject(Injections.newCustom("validation_failed")
                                    .add(InvokePointBuilder.newInvokePoint()
                                                           .onClass(StorageAttachedIndexGroup.class)
                                                           .onMethod("validateSSTableAttachedIndexes")
                                                           .atExceptionExit())
                                    .add(ActionBuilder.newActionBuilder()
                                                      .actions()
                                                      .doAction(StaleSameNameIndexComponentsStreamingTest.class.getName() + ".validationFailed($^)"))
                                    .build());
        Future<StreamState> stream = streamEntireSSTableToSelf(cfs);
        try
        {
            streamHold.awaitHeld();
            dropIndex("DROP INDEX %s." + INDEX);
            createIndex("CREATE INDEX " + INDEX + " ON %s(a) USING 'sai'");
            waitForTableIndexesQueryable();
            streamHold.release();
            assertThatThrownBy(() -> stream.get(60, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
            synchronized (validationFailures)
            {
                assertThat(validationFailures).singleElement()
                                              .isInstanceOf(IllegalStateException.class)
                                              .extracting(Throwable::getMessage)
                                              .asString()
                                              .contains("Incomplete or obsolete per-column index build");
            }
        }
        finally
        {
            Injections.deleteAll();
            Injections.Hold.releaseAll();
        }
        assertThat(cfs.getLiveSSTables()).hasSize(1);
        assertIndexCoversLiveSSTables(cfs);

        streamEntireSSTableToSelf(cfs).get(60, TimeUnit.SECONDS);
        assertThat(cfs.getLiveSSTables()).hasSize(2);
        assertIndexCoversLiveSSTables(cfs);
    }

    /** Counts the index builds of SSTables from now on. */
    private static Injections.Counter countBuilds() throws Throwable
    {
        Injections.Counter builds = Injections.newCounter("builds")
                                              .add(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndexBuilder.class).onMethod("build"))
                                              .build();
        Injections.inject(builds);
        return builds;
    }

    private File completionMarker(ColumnFamilyStore cfs, SSTableReader sstable, IndexMetadata index)
    {
        return StorageAttachedIndexGroup.getIndexGroup(cfs)
                                        .descriptorFor(sstable)
                                        .perIndexComponents(getIndexContext(index.name))
                                        .get(IndexComponentType.COLUMN_COMPLETION_MARKER)
                                        .file();
    }

    /** Table with an index {@link #INDEX} on column t, another one on column o, and one SSTable of 100 rows. */
    private ColumnFamilyStore createTableWithStaleIndex() throws Throwable
    {
        createTable(SCHEMA);
        disableCompaction();
        createIndex("CREATE INDEX " + INDEX + " ON %s(t) USING 'sai'");
        createIndex("CREATE INDEX other_idx ON %s(o) USING 'sai'");
        waitForTableIndexesQueryable();
        for (int pk = 0; pk < 100; pk++)
            execute("INSERT INTO %s (pk, t, a, o) VALUES (?, ?, ?, ?)", pk, "t" + pk, "a" + pk % 7, pk);
        flush();
        return getCurrentColumnFamilyStore();
    }

    /** Streams the partitions of the first half of the token range of the table's SSTable to this node. */
    static Future<StreamState> streamHalfToSelf(ColumnFamilyStore cfs) throws Exception
    {
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        List<Token> tokens = new ArrayList<>();
        try (KeyIterator keys = sstable.keyIterator())
        {
            while (keys.hasNext())
                tokens.add(keys.next().getToken());
        }
        Collections.sort(tokens);
        List<Range<Token>> ranges = Range.normalize(Collections.singletonList(new Range<>(sstable.getPartitioner().getMinimumToken(),
                                                                                          tokens.get(tokens.size() / 2))));
        CassandraOutgoingFile stream = outgoingFile(sstable, ranges);
        assertThat(stream.computeShouldStreamEntireSSTables()).isFalse();
        return streamToSelf(stream);
    }

    /** Streams the table's SSTable whole to this node, with its index components. */
    private static Future<StreamState> streamEntireSSTableToSelf(ColumnFamilyStore cfs)
    {
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        Token minimum = sstable.getPartitioner().getMinimumToken();
        CassandraOutgoingFile stream = outgoingFile(sstable, Range.normalize(Collections.singletonList(new Range<>(minimum, minimum))));
        assertThat(stream.computeShouldStreamEntireSSTables()).isTrue();
        return streamToSelf(stream);
    }

    private static CassandraOutgoingFile outgoingFile(SSTableReader sstable, List<Range<Token>> ranges)
    {
        return new CassandraOutgoingFile(StreamOperation.OTHER,
                                         sstable.ref(),
                                         sstable.getPositionsForRanges(ranges),
                                         ranges,
                                         sstable.estimatedKeysForRanges(ranges));
    }

    private static Future<StreamState> streamToSelf(CassandraOutgoingFile stream)
    {
        return new StreamPlan(StreamOperation.OTHER).transferStreams(FBUtilities.getBroadcastAddressAndPort(), Collections.singletonList(stream))
                                                    .execute();
    }

    /** The index on a has the terms of a ("a0" to "a6"), never those of the stale index on t ("t0" to "t99"), if any. */
    private void assertNoStaleTerms() throws Exception
    {
        for (SSTableIndex index : getIndexContext(INDEX).getView().getIndexes())
        {
            if (index.minTerm() == null)
                continue;
            assertThat(ByteBufferUtil.string(index.minTerm())).startsWith("a");
            assertThat(ByteBufferUtil.string(index.maxTerm())).startsWith("a");
        }
    }

    private void assertIndexCoversLiveSSTables(ColumnFamilyStore cfs) throws Exception
    {
        assertNoStaleTerms();
        Set<SSTableReader> indexed = getIndexContext(INDEX).getView().getIndexes().stream().map(SSTableIndex::getSSTable).collect(Collectors.toSet());
        assertThat(indexed).containsExactlyInAnyOrderElementsOf(cfs.getLiveSSTables());
        assertThat(execute("SELECT pk FROM %s WHERE a = 'a3'")).hasSize(14);
    }
}
