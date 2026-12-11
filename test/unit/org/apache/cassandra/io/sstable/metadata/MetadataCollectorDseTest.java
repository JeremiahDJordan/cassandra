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

package org.apache.cassandra.io.sstable.metadata;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The cell count histogram of the sstables written in storage_compatibility_mode DSE_6_8 and DSE_6_9 has the 114
 * buckets (115 entries on disk) of the sstables DSE 6.8.65 and 6.9.26 wrote; other modes write 118 (CASSANDRA-15164).
 * The partition size histogram has DSE's 150 buckets in every mode.
 */
public class MetadataCollectorDseTest extends CQLTester
{
    private StorageCompatibilityMode modeBefore;

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    @Test
    public void testHistogramsOfDseWrittenSSTables() throws IOException
    {
        List<StatsMetadata> dseStats = dseWrittenStats();
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThat(MetadataCollector.defaultStatsMetadata().estimatedCellPerPartitionCount.getBuckets(false)).hasSize(115);
            for (StatsMetadata dse : dseStats)
            {
                assertThat(dse.estimatedCellPerPartitionCount.getBucketOffsets()).isEqualTo(MetadataCollector.defaultCellPerPartitionCountHistogram().getBucketOffsets());
                assertThat(dse.estimatedPartitionSize.getBucketOffsets()).isEqualTo(MetadataCollector.defaultPartitionSizeHistogram().getBucketOffsets());
            }
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        assertThat(MetadataCollector.defaultStatsMetadata().estimatedCellPerPartitionCount.getBuckets(false)).hasSize(119);
        for (StatsMetadata dse : dseStats)
            assertThat(dse.estimatedPartitionSize.getBucketOffsets()).isEqualTo(MetadataCollector.defaultPartitionSizeHistogram().getBucketOffsets());
    }

    @Test
    public void testFlushAndCompaction() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        disableCompaction();

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        writeRows(0);
        flush();
        assertThat(readStats().estimatedCellPerPartitionCount.getBuckets(false)).hasSize(119);

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        writeRows(3);
        flush();
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(2);
        compact();
        StatsMetadata compacted = readStats();
        assertThat(compacted.estimatedCellPerPartitionCount.getBuckets(false)).hasSize(115);
        assertThat(compacted.estimatedCellPerPartitionCount.getBucketOffsets()).isEqualTo(dseWrittenStats().get(0).estimatedCellPerPartitionCount.getBucketOffsets());
        assertThat(compacted.estimatedCellPerPartitionCount.count()).isEqualTo(6);
        assertThat(compacted.estimatedPartitionSize.getBuckets(false)).hasSize(151);
    }

    // three partitions of two rows from firstPk
    private void writeRows(int firstPk) throws Throwable
    {
        for (int pk = firstPk; pk < firstPk + 3; pk++)
        {
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 0, 'a')", pk);
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, 'b')", pk);
        }
    }

    // the stats of the table's one live sstable, read back from disk
    private StatsMetadata readStats() throws IOException
    {
        List<SSTableReader> sstables = new ArrayList<>(getCurrentColumnFamilyStore().getLiveSSTables());
        assertThat(sstables).hasSize(1);
        Descriptor descriptor = sstables.get(0).descriptor;
        return (StatsMetadata) descriptor.getMetadataSerializer().deserialize(descriptor, MetadataType.STATS);
    }

    // the stats of sstables DSE wrote: the collection table of each version, system.paxos of DSE 6.9.26 and
    // system_auth.role_permissions of DSE 6.8.65
    private static List<StatsMetadata> dseWrittenStats() throws IOException
    {
        List<StatsMetadata> stats = new ArrayList<>();
        for (DseVersion version : DseVersion.values())
            stats.add(stats(DseFixtures.sstableDirectory(version), 1));
        stats.add(stats(DseFixtures.dse6926PaxosSSTableDirectory(), 4));
        stats.add(stats(DseFixtures.schemaDataDirectory().resolve("system_auth").resolve("role_permissions-3afbe79f219431a7add7f5ab90d8ec9c"), 1));
        return stats;
    }

    private static StatsMetadata stats(Path directory, int generation) throws IOException
    {
        Descriptor descriptor = new Descriptor("bb", new File(directory), "ks", "t", new SequenceBasedSSTableId(generation), BtiFormat.getInstance());
        assertThat(descriptor.fileFor(Components.STATS).exists()).as("%s", descriptor).isTrue();
        return (StatsMetadata) descriptor.getMetadataSerializer().deserialize(descriptor, MetadataType.STATS);
    }
}
