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

package org.apache.cassandra.index.sai.plan;

import java.util.Arrays;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class QueryControllerTest extends SAITester
{
    private static final long GIB = 1L << 30;

    @Test
    public void testMaxFilterThenSortKeysFromHeap()
    {
        // an eighth of the heap at 1 KiB per key, shared by concurrent_reads
        assertEquals(32768, QueryController.maxFilterThenSortKeys(8 * GIB, 32));
        assertEquals(98304, QueryController.maxFilterThenSortKeys(24 * GIB, 32));
    }

    @Test
    public void testMultiRangeCountsSSTableRowsOnce()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int) " +
                    "WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        for (int pk = 0; pk < 100; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk % 5);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertEquals(1, cfs.getLiveSSTables().size());
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();

        SelectStatement stmt = (SelectStatement) QueryProcessor.parseStatement(formatQuery("SELECT * FROM %s WHERE v = 1"),
                                                                               ClientState.forInternalCalls());
        PartitionRangeReadCommand rangeCmd = (PartitionRangeReadCommand) stmt.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());

        // Split the full range into 4 consecutive ranges that all intersect the single SSTable.
        IPartitioner partitioner = cfs.getPartitioner();
        AbstractBounds<PartitionPosition> full = rangeCmd.dataRange().keyRange();
        Token mid = partitioner.midpoint(sstable.first.getToken(), sstable.last.getToken());
        Token q1 = partitioner.midpoint(sstable.first.getToken(), mid);
        Token q3 = partitioner.midpoint(mid, sstable.last.getToken());
        Pair<AbstractBounds<PartitionPosition>, AbstractBounds<PartitionPosition>> halves = full.split(mid.maxKeyBound());
        Pair<AbstractBounds<PartitionPosition>, AbstractBounds<PartitionPosition>> leftQuarters = halves.left.split(q1.maxKeyBound());
        Pair<AbstractBounds<PartitionPosition>, AbstractBounds<PartitionPosition>> rightQuarters = halves.right.split(q3.maxKeyBound());
        List<AbstractBounds<PartitionPosition>> fourRanges = Arrays.asList(leftQuarters.left, leftQuarters.right, rightQuarters.left, rightQuarters.right);

        MultiRangeReadCommand multiCmd = MultiRangeReadCommand.create(rangeCmd, fourRanges, true);

        IndexFeatureSet featureSet = Version.current(KEYSPACE).onDiskFormat().indexFeatureSet();
        QueryController singleController = new QueryController(cfs, rangeCmd, featureSet, new QueryContext(), null);
        QueryController multiController = new QueryController(cfs, multiCmd, featureSet, new QueryContext(), null);

        Plan.TableMetrics singleMetrics = singleController.planFactory.tableMetrics;
        Plan.TableMetrics multiMetrics = multiController.planFactory.tableMetrics;
        assertEquals(sstable.getTotalRows(), singleMetrics.rows);
        assertEquals(sstable.getTotalRows(), multiMetrics.rows);
        assertEquals(singleMetrics.avgCellsPerRow, multiMetrics.avgCellsPerRow, 0.0);
        assertEquals(singleMetrics.avgBytesPerRow, multiMetrics.avgBytesPerRow, 0.0);
        assertEquals(1, multiMetrics.sstables);
        assertTrue(multiMetrics.avgCellsPerRow > 0.0);
        assertTrue(multiMetrics.avgBytesPerRow > 0.0);
    }
}
