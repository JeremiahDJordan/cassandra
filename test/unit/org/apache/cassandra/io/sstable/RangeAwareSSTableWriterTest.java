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

package org.apache.cassandra.io.sstable;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.UpdateBuilder;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.DiskBoundaries;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.commitlog.IntervalSet;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.lifecycle.TransactionAlreadyCompletedException;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.utils.Throwables;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class RangeAwareSSTableWriterTest
{
    public static final String KEYSPACE1 = "Keyspace1";
    public static final String CF_STANDARD = "Standard1";
    public static final String CF_STCS = "Stcs1";
    public static final String CF_UCS = "Ucs1";

    public static ColumnFamilyStore cfs;

    @BeforeClass
    public static void defineSchema() throws Exception
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            config.partitioner = Murmur3Partitioner.class.getName();
            return config;
        });
        SchemaLoader.cleanupAndLeaveDirs();
        ServerTestUtils.prepareServerNoRegister();
        SchemaLoader.createKeyspace(KEYSPACE1,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE1, CF_STANDARD)
                                                .partitioner(Murmur3Partitioner.instance),
                                    SchemaLoader.standardCFMD(KEYSPACE1, CF_STCS)
                                                .partitioner(Murmur3Partitioner.instance)
                                                .compaction(CompactionParams.stcs(Collections.emptyMap())),
                                    SchemaLoader.standardCFMD(KEYSPACE1, CF_UCS)
                                                .partitioner(Murmur3Partitioner.instance)
                                                .compaction(CompactionParams.ucs(Collections.emptyMap())));
        Keyspace keyspace = Keyspace.open(KEYSPACE1);
        cfs = keyspace.getColumnFamilyStore(CF_STANDARD);
        cfs.clearUnsafe();
        cfs.disableAutoCompaction();
    }

    @Test
    public void testAccessWriterBeforeAppend() throws IOException
    {

        SchemaLoader.insertData(KEYSPACE1, CF_STANDARD, 0, 1);
        Util.flush(cfs);

        LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.STREAM, cfs.metadata);

        RangeAwareSSTableWriter writer = new RangeAwareSSTableWriter(cfs,
                                                                     0,
                                                                     0,
                                                                     null,
                                                                     false,
                                                                     DatabaseDescriptor.getSelectedSSTableFormat(),
                                                                     IntervalSet.empty(),
                                                                     0,
                                                                     0,
                                                                     txn,
                                                                     SerializationHeader.make(cfs.metadata(),
                                                                                              cfs.getLiveSSTables()));
        assertEquals(cfs.metadata.id, writer.getTableId());
        assertEquals(0L, writer.getBytesWritten());
        assertEquals(0L, writer.getOnDiskBytesWritten());
    }

    @Test
    public void testOpenResultAfterPrepareToCommit() throws IOException
    {
        LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.STREAM, cfs.metadata);

        RangeAwareSSTableWriter writer = new RangeAwareSSTableWriter(cfs,
                                                                     1,
                                                                     0,
                                                                     null,
                                                                     false,
                                                                     DatabaseDescriptor.getSelectedSSTableFormat(),
                                                                     IntervalSet.empty(),
                                                                     0,
                                                                     0,
                                                                     txn,
                                                                     SerializationHeader.makeWithoutStats(cfs.metadata()));
        writer.append(UpdateBuilder.create(cfs.metadata(), "key").newRow("name").add("val", "value").build().unfilteredIterator());

        // the order SSTableTxnSingleStreamWriter finishes a received stream in
        writer.prepareToCommit();
        writer.openResult(null);
        txn.prepareToCommit();
        Throwables.maybeFail(writer.commit(txn.commit(null)));

        assertEquals(1, writer.finished().size());
    }

    @Test
    public void testAbortAfterStreamAbortedSizeTiered()
    {
        testAbortAfterStreamAborted(Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STCS));
    }

    @Test
    public void testAbortAfterStreamAbortedUnified()
    {
        testAbortAfterStreamAborted(Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_UCS));
    }

    private static void testAbortAfterStreamAborted(ColumnFamilyStore cfs)
    {
        SSTableFlushObserver observer = mock(SSTableFlushObserver.class);
        Index.Group indexGroup = mock(Index.Group.class);
        when(indexGroup.getFlushObserver(any(), any(), any(), anyLong())).thenReturn(observer);

        LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.STREAM, cfs.metadata);
        SSTableMultiWriter writer = cfs.getCompactionStrategy().createSSTableMultiWriter(cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables()),
                                                                                         1,
                                                                                         0,
                                                                                         null,
                                                                                         false,
                                                                                         IntervalSet.empty(),
                                                                                         0,
                                                                                         SerializationHeader.makeWithoutStats(cfs.metadata()),
                                                                                         Collections.singleton(indexGroup),
                                                                                         txn);
        writer.append(new RowUpdateBuilder(cfs.metadata(), 0, "key").clustering("c").add("val", "v").build()
                                                                      .getPartitionUpdate(cfs.metadata()).unfilteredIterator());

        // a failed stream session aborts its transaction while a file is still being received
        txn.abort();

        assertThat(writer.abort(null)).isInstanceOf(TransactionAlreadyCompletedException.class);
        verify(observer).abort(any());
    }

    @Test
    public void testAbortAfterFailedWriterSwitch() throws IOException
    {
        ColumnFamilyStore store = spy(cfs);
        DecoratedKey[] keys = { Util.dk("key1"), Util.dk("key2") };
        Arrays.sort(keys);
        Directories.DataDirectory directory = store.getDirectories().getWriteableLocations()[0];
        DiskBoundaries boundaries = new DiskBoundaries(store,
                                                       new Directories.DataDirectory[]{ directory, directory },
                                                       Arrays.asList(keys[0].getToken(), store.getPartitioner().getMaximumTokenForSplitting()),
                                                       null,
                                                       0);
        doReturn(boundaries).when(store).getDiskBoundaries();
        SSTableMultiWriter firstWriter = mock(SSTableMultiWriter.class);
        RuntimeException failure = new RuntimeException("failed to create the writer");
        doReturn(firstWriter).doThrow(failure).when(store).createSSTableMultiWriter(any(), anyLong(), anyLong(), any(), anyBoolean(), any(), anyInt(), any(), any());

        LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.STREAM, store.metadata);
        RangeAwareSSTableWriter writer = new RangeAwareSSTableWriter(store,
                                                                     2,
                                                                     0,
                                                                     null,
                                                                     false,
                                                                     DatabaseDescriptor.getSelectedSSTableFormat(),
                                                                     IntervalSet.empty(),
                                                                     0,
                                                                     0,
                                                                     txn,
                                                                     SerializationHeader.makeWithoutStats(store.metadata()));
        writer.append(partition(store, keys[0]));
        assertThatThrownBy(() -> writer.append(partition(store, keys[1]))).isSameAs(failure);

        assertThat(writer.abort(null)).isNull();
        verify(firstWriter).abort(any());
        txn.abort();
    }

    private static UnfilteredRowIterator partition(ColumnFamilyStore cfs, DecoratedKey key)
    {
        return new RowUpdateBuilder(cfs.metadata(), 0, key.getKey()).clustering("c").add("val", "v").build().getPartitionUpdate(cfs.metadata()).unfilteredIterator();
    }
}
