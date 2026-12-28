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
package org.apache.cassandra.index.sai.memory;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.mockito.Mockito;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.junit.Assert.assertEquals;

/**
 * Reads the keys of a memtable during its first write. The index transaction is committed when the partition is in the
 * memtable and the operation count is still 0.
 */
@RunWith(Parameterized.class)
public class MemtableKeyRangeIteratorFirstWriteTest extends SAITester
{
    @Parameterized.Parameter
    public String memtableClass;

    @Parameterized.Parameters(name = "memtable={0}")
    public static List<Object[]> parameters()
    {
        return Arrays.asList(new Object[]{ "SkipListMemtable" }, new Object[]{ "TrieMemtable" });
    }

    @Test
    public void testReadDuringFirstWrite()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH memtable = { 'class': '" + memtableClass + "' }");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable memtable = cfs.getTracker().getView().getCurrentMemtable();
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(cfs.metadata(), 1);
        builder.row().add("v", 1);
        PartitionUpdate update = builder.build();

        AtomicReference<DecoratedKey> readKey = new AtomicReference<>();
        UpdateTransaction readOnCommit = Mockito.mock(UpdateTransaction.class);
        Mockito.doAnswer(invocation -> {
            readKey.set(firstKey(cfs, memtable));
            return null;
        }).when(readOnCommit).commit();

        try (OpOrder.Group group = Keyspace.writeOrder.start())
        {
            memtable.put(update, readOnCommit, group);
        }
        assertEquals(update.partitionKey(), readKey.get());
    }

    private static DecoratedKey firstKey(ColumnFamilyStore cfs, Memtable memtable) throws Exception
    {
        PrimaryKey.Factory factory = PrimaryKey.factory(cfs.metadata().comparator,
                                                        Version.current(KEYSPACE).onDiskFormat().indexFeatureSet());
        PartitionPosition min = cfs.getPartitioner().getMinimumToken().minKeyBound();
        try (MemtableKeyRangeIterator iterator = new MemtableKeyRangeIterator(memtable, factory, new Range<>(min, min)))
        {
            return iterator.next().partitionKey();
        }
    }
}
