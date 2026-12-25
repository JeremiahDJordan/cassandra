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

import java.nio.ByteBuffer;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.UpdateBuilder;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;

/**
 * An online scrub that drops a partition after a part of it was written to disk doesn't affect reads of the other partitions.
 */
public class ScrubFailedPartitionTest extends CQLTester
{
    private final Config.DiskAccessMode diskAccessMode = DatabaseDescriptor.getDiskAccessMode();
    private final SSTableFormat<?, ?> format = DatabaseDescriptor.getSelectedSSTableFormat();
    private final int openInterval = DatabaseDescriptor.getSSTablePreemptiveOpenIntervalInMiB();

    @Before
    public void openEarlyAndMap()
    {
        // big doesn't open an sstable early with so few partitions
        DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get(BtiFormat.NAME));
        DatabaseDescriptor.setDiskAccessMode(Config.DiskAccessMode.mmap);
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(0);
    }

    @After
    public void restoreConfig()
    {
        DatabaseDescriptor.setDiskAccessMode(diskAccessMode);
        DatabaseDescriptor.setSelectedSSTableFormat(format);
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(openInterval);
    }

    @Test
    public void testReadsAfterScrub() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v blob, t text, PRIMARY KEY (k, c)) WITH compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 16}");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        List<Integer> keys = IntStream.range(0, 4).boxed()
                                      .sorted(Comparator.comparing(k -> cfs.getPartitioner().decorateKey(Int32Type.instance.decompose(k))))
                                      .collect(Collectors.toList());

        insert(keys.get(0), 10);
        insert(keys.get(1), 10);
        // The third partition compresses well, fills the first chunk, and fails at its last row, which isn't valid UTF-8
        for (int c = 0; c < 40; c++)
            execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", keys.get(2), c, ByteBuffer.allocate(1000));
        new Mutation(UpdateBuilder.create(cfs.metadata(), keys.get(2)).newRow(40).add("t", ByteBuffer.wrap(new byte[]{ (byte) 0xff })).build()).apply();
        // The fourth partition makes the first chunk larger than it was with the third
        insert(keys.get(3), 15000);
        flush();

        cfs.scrub(true, IScrubber.options().skipCorrupted().checkData().build(), 1);

        assertRowCount(execute("SELECT * FROM %s WHERE k = ?", keys.get(2)), 0);
        for (int partition : new int[]{ 0, 1, 3 })
            assertRowCount(execute("SELECT * FROM %s WHERE k = ?", keys.get(partition)), 1);
    }

    private void insert(int key, int size)
    {
        execute("INSERT INTO %s (k, c, v) VALUES (?, 0, ?)", key, SSTableWriterTestBase.random(key, size));
    }
}
