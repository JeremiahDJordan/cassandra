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
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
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
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexDefinitionDigest;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.KeyIterator;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamPlan;
import org.apache.cassandra.streaming.StreamState;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.IMMUTABLE_SAI_COMPONENTS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * SSTables streamed (not whole) while an index is dropped and created again with the same name. The node streams half
 * of an SSTable of the table to itself.
 */
public class StaleSameNameIndexComponentsStreamingTest extends SAITester
{
    private static final String SCHEMA = "CREATE TABLE %s (pk int PRIMARY KEY, t text, a ascii, o int)";
    private static final String INDEX = "stale_idx";

    // the tracker whose addition of streamed SSTables the adding hold takes
    private static volatile Tracker addingTo;

    private boolean defaultImmutableSetting;

    @Before
    public void saveImmutableSetting()
    {
        defaultImmutableSetting = IMMUTABLE_SAI_COMPONENTS.getBoolean();
    }

    @After
    public void restoreImmutableSettingAndInjections()
    {
        IMMUTABLE_SAI_COMPONENTS.setBoolean(defaultImmutableSetting);
        Injections.deleteAll();
        Injections.Hold.releaseAll();
        addingTo = null;
    }

    // called by Byteman
    public static boolean isStreamAdding(Tracker tracker, OperationType operationType)
    {
        return tracker == addingTo && operationType == OperationType.STREAM;
    }

    /**
     * A stream written for the stale index is about to add its SSTable when the table has no index of that name; the
     * new index of the same name is created and built before the SSTable is added: the new index doesn't use the stale
     * files, and builds the SSTable once it is added.
     */
    @Test
    public void testStreamAddingBeforeCreateAddedAfterBuild() throws Throwable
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
            Injections.Hold addingHold = Injections.newHold("adding")
                                                   .add(InvokePointBuilder.newInvokePoint()
                                                                          .onClass(Tracker.class)
                                                                          .onMethod("addSSTablesInternal")
                                                                          .atInvoke("setupOnline"))
                                                   .withLastActionBuilder(action -> action.conditions()
                                                                                          .when(StaleSameNameIndexComponentsStreamingTest.class.getName() + ".isStreamAdding($0, $2)"))
                                                   .build();
            Injections.inject(addingHold);
            streamHold.release();
            addingHold.awaitHeld();
            createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'");
            waitForTableIndexesQueryable();
            addingHold.release();
            stream.get(60, TimeUnit.SECONDS);
            assertThat(cfs.getLiveSSTables()).hasSize(2);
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
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            for (IndexMetadata index : cfs.metadata().indexes)
            {
                File marker = group.descriptorFor(sstable)
                                   .perIndexComponents(getIndexContext(index.name))
                                   .get(IndexComponentType.COLUMN_COMPLETION_MARKER)
                                   .file();
                assertThat(Files.readAllBytes(marker.toPath())).isEqualTo(IndexDefinitionDigest.markerContent(index));
            }
        }
    }

    /** Table with an index {@link #INDEX} on column t, another one on column o, and one SSTable of 100 rows. */
    private ColumnFamilyStore createTableWithStaleIndex() throws Throwable
    {
        return createTableWithStaleIndex(true);
    }

    /** Table with an index {@link #INDEX} on column t, possibly another one on column o, and one SSTable of 100 rows. */
    private ColumnFamilyStore createTableWithStaleIndex(boolean otherIndex) throws Throwable
    {
        IMMUTABLE_SAI_COMPONENTS.setBoolean(false);
        createTable(SCHEMA);
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(t) USING 'StorageAttachedIndex'");
        if (otherIndex)
            createIndex("CREATE CUSTOM INDEX other_idx ON %s(o) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();
        for (int pk = 0; pk < 100; pk++)
            execute("INSERT INTO %s (pk, t, a, o) VALUES (?, ?, ?, ?)", pk, "t" + pk, "a" + pk % 7, pk);
        flush();
        return getCurrentColumnFamilyStore();
    }

    /** Streams the partitions of the first half of the token range of the table's SSTable to this node. */
    private static Future<StreamState> streamHalfToSelf(ColumnFamilyStore cfs) throws Exception
    {
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        List<Token> tokens = new ArrayList<>();
        try (KeyIterator keys = KeyIterator.forSSTable(sstable))
        {
            while (keys.hasNext())
                tokens.add(keys.next().getToken());
        }
        Collections.sort(tokens);
        List<Range<Token>> ranges = Range.normalize(Collections.singletonList(new Range<>(sstable.getPartitioner().getMinimumToken(),
                                                                                          tokens.get(tokens.size() / 2))));
        CassandraOutgoingFile stream = new CassandraOutgoingFile(StreamOperation.OTHER,
                                                                 sstable.ref(),
                                                                 sstable.getPositionsForRanges(ranges),
                                                                 ranges,
                                                                 sstable.estimatedKeysForRanges(ranges));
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
