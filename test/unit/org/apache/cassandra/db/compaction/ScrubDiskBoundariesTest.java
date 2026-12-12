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

package org.apache.cassandra.db.compaction;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.UpdateBuilder;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.DiskBoundaries;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.service.ActiveRepairService.NO_PENDING_REPAIR;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class ScrubDiskBoundariesTest extends CQLTester
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.prepareServerNoRegister();
        ServerTestUtils.markCMS();
    }

    @Test
    public void testScrubWritesEachPartitionToItsDisk() throws Throwable
    {
        ClusterMetadataTestHelper.register(FBUtilities.getBroadcastAddressAndPort());
        ClusterMetadataTestHelper.join(FBUtilities.getBroadcastAddressAndPort(), BootStrapper.getRandomTokens(ClusterMetadata.current(), 10));
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Path tmpDir = Files.createTempDirectory("ScrubDiskBoundariesTest");
        List<Directories.DataDirectory> dataDirectories = Lists.newArrayList(new Directories.DataDirectory(new File(tmpDir, "1")),
                                                                             new Directories.DataDirectory(new File(tmpDir, "2")),
                                                                             new Directories.DataDirectory(new File(tmpDir, "3")));
        Directories directories = new Directories(cfs.metadata(), dataDirectories);
        ColumnFamilyStore store = new ColumnFamilyStore(cfs.keyspace, cfs.getTableName(), Util.newSeqGen(), cfs.metadata(), directories, false, false, true);
        store.disableAutoCompaction();
        try
        {
            // one sstable on the first disk with keys of every disk
            List<Integer> keys = IntStream.range(0, 100).boxed()
                                          .sorted((a, b) -> store.decorateKey(Int32Type.instance.decompose(a)).compareTo(store.decorateKey(Int32Type.instance.decompose(b))))
                                          .collect(Collectors.toList());
            SerializationHeader header = new SerializationHeader(true, cfs.metadata(), cfs.metadata().regularAndStaticColumns(), EncodingStats.NO_STATS);
            try (SSTableTxnWriter writer = SSTableTxnWriter.create(store.metadata, store.newSSTableDescriptor(directories.getLocationForDisk(dataDirectories.get(0))), keys.size(), 0, NO_PENDING_REPAIR, false, header, Collections.emptyList(), store))
            {
                for (int k : keys)
                    writer.append(UpdateBuilder.create(cfs.metadata(), k).newRow().add("v", k).build().unfilteredIterator());
                store.addSSTables(writer.finish(true, null));
            }
            DiskBoundaries boundaries = store.getDiskBoundaries();
            SSTableReader input = Iterables.getOnlyElement(store.getLiveSSTables());
            assertNotEquals(boundaries.getCorrectDiskForKey(input.getFirst()), boundaries.getCorrectDiskForKey(input.getLast()));

            assertEquals(CompactionManager.AllSSTableOpStatus.SUCCESSFUL,
                         CompactionManager.instance.performScrub(store, IScrubber.options().checkData().build(), 1));

            assertTrue(store.getLiveSSTables().size() > 1);
            long rows = 0;
            for (SSTableReader sstable : store.getLiveSSTables())
            {
                Directories.DataDirectory disk = boundaries.getCorrectDiskForKey(sstable.getFirst());
                assertEquals(disk, boundaries.getCorrectDiskForKey(sstable.getLast()));
                assertEquals(directories.getLocationForDisk(disk), sstable.descriptor.directory);
                rows += sstable.getTotalRows();
            }
            assertEquals(keys.size(), rows);
        }
        finally
        {
            // the store shares the table's metrics
            store.getTracker().dropSSTables();
        }
    }
}
