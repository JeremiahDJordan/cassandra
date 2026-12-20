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

package org.apache.cassandra.db.memtable;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.btree.BTreeSet;

import static org.junit.Assert.assertFalse;

public class MemtableReadOffheapObjectsTest extends CQLTester
{
    // Overrides CQLTester.setUpClass to run before it
    @BeforeClass
    public static void setUpClass()
    {
        ServerTestUtils.daemonInitialization();
        DatabaseDescriptor.getRawConfig().memtable_allocation_type = Config.MemtableAllocationType.offheap_objects;
        CQLTester.prepareServer();
    }

    @Test
    public void testRangeReadByNamesReturnsRowsOnHeap()
    {
        createTable("CREATE TABLE %s (pk int, c int, v int, PRIMARY KEY (pk, c)) WITH memtable = 'skiplist'");
        execute("INSERT INTO %s (pk, c, v) VALUES (0, 0, 0)");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        ClusteringIndexNamesFilter filter = new ClusteringIndexNamesFilter(BTreeSet.of(metadata.comparator, Clustering.make(ByteBufferUtil.bytes(0))), false);
        try (UnfilteredPartitionIterator partitions = cfs.getCurrentMemtable().partitionIterator(ColumnFilter.all(metadata),
                                                                                                 DataRange.allData(metadata.partitioner, filter),
                                                                                                 SSTableReadsListener.NOOP_LISTENER);
             UnfilteredRowIterator partition = partitions.next())
        {
            Row row = (Row) partition.next();
            assertFalse(row.clustering().bufferAt(0).isDirect());
            assertFalse(row.getCell(metadata.getColumn(ByteBufferUtil.bytes("v"))).buffer().isDirect());
        }
    }

    @Test
    public void testRangeReadByNamesWithLimitInRangeTombstone() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, c int, v int, PRIMARY KEY (pk, c)) WITH memtable = 'skiplist'");
        execute("DELETE FROM %s USING TIMESTAMP 1 WHERE pk = 0 AND c >= 0 AND c <= 2");
        flush();
        execute("INSERT INTO %s (pk, c, v) VALUES (0, 0, 0) USING TIMESTAMP 2");
        execute("INSERT INTO %s (pk, c, v) VALUES (0, 1, 1) USING TIMESTAMP 2");

        assertRows(execute("SELECT * FROM %s WHERE c IN (0, 1) LIMIT 1 ALLOW FILTERING"), row(0, 0, 0));
    }
}
