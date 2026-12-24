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

package org.apache.cassandra.io.util;

import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;

import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

public class BtiReadPrefetchingTest extends CQLTester
{
    @BeforeClass
    public static void setUpClass()
    {
        CassandraRelevantProperties.READ_PREFETCHING_SIZE_KB.setInt(64);
        CQLTester.setUpClass();
    }

    @Before
    public void assumeBti()
    {
        Assume.assumeTrue(BtiFormat.isSelected());
    }

    @Test
    public void testPartitionWithoutRowIndex()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        DecoratedKey key = cfs.decorateKey(ByteBufferUtil.bytes(1));

        for (boolean reversed : new boolean[]{ false, true })
        {
            // looking up the key reads the same indexes, but doesn't prefetch the partition
            long before = prefetched();
            assertThat(sstable.getPosition(key, SSTableReader.Operator.EQ)).isNotNegative();
            long prefetchedByLookup = prefetched() - before;

            before = prefetched();
            try (UnfilteredRowIterator partition = sstable.rowIterator(key, Slices.ALL, ColumnFilter.all(cfs.metadata()), reversed, SSTableReadsListener.NOOP_LISTENER))
            {
                assertThat(Iterators.size(partition)).isEqualTo(1);
            }
            assertThat(prefetched() - before).isGreaterThan(prefetchedByLookup);
        }
    }

    private static long prefetched()
    {
        return PrefetchingRebufferer.metrics.prefetched.getCount();
    }
}
