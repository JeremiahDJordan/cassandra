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

import java.util.Collection;
import java.util.stream.Collectors;

import com.google.common.collect.Iterables;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReaderWithFilter;
import org.apache.cassandra.utils.OutputHandler;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The upgraded sstable's bloom filter is sized for the partitions of the original sstable, not for its rows.
 */
@RunWith(Parameterized.class)
public class UpgraderTest extends CQLTester
{
    private static final int PARTITIONS = 1000;

    @Parameterized.Parameter
    public String formatName;

    private SSTableFormat<?, ?> savedFormat;

    @Parameterized.Parameters(name = "format={0}")
    public static Collection<Object[]> parameters()
    {
        DatabaseDescriptor.daemonInitialization();
        return DatabaseDescriptor.getSSTableFormats()
                                 .keySet()
                                 .stream()
                                 .sorted()
                                 .map(name -> new Object[]{ name })
                                 .collect(Collectors.toList());
    }

    @Before
    public void selectFormat()
    {
        savedFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get(formatName));
    }

    @After
    public void restoreFormat()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(savedFormat);
    }

    @Test
    public void testFilterSizeWithWidePartitions() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        for (int pk = 0; pk < PARTITIONS; pk++)
            for (int ck = 0; ck < 10; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, ck);
        assertUpgradedFilterSize();
    }

    @Test
    public void testFilterSizeWithPartitionDeletionsOnly() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        for (int pk = 0; pk < PARTITIONS; pk++)
            execute("DELETE FROM %s WHERE pk = ?", pk);
        assertUpgradedFilterSize();
    }

    private void assertUpgradedFilterSize()
    {
        disableCompaction();
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        assertThat(sstable.descriptor.getFormat().name()).isEqualTo(formatName);
        long flushedSize = ((SSTableReaderWithFilter) sstable).getFilterSerializedSize();

        try (LifecycleTransaction txn = cfs.getTracker().tryModify(sstable, OperationType.UPGRADE_SSTABLES))
        {
            new Upgrader(cfs, txn, new OutputHandler.LogOutput()).upgrade(false);
        }

        SSTableReader upgraded = Iterables.getOnlyElement(cfs.getLiveSSTables());
        assertThat(upgraded).isNotSameAs(sstable);
        // the big format estimates the key count from its index summary, which rounds it up
        assertThat(((SSTableReaderWithFilter) upgraded).getFilterSerializedSize()).isBetween(flushedSize, 2 * flushedSize);
    }
}
