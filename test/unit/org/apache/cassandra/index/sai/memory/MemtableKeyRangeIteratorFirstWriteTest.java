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

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.mockito.AdditionalAnswers;
import org.mockito.Mockito;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.utils.PrimaryKey;

import static org.junit.Assert.assertEquals;

/**
 * Reads the keys of a memtable as during its first write, when the partition is in the memtable and the operation count
 * is still 0.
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
    public void testReadDuringFirstWrite() throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH memtable = { 'class': '" + memtableClass + "' }");
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable current = cfs.getTracker().getView().getCurrentMemtable();
        Memtable memtable = Mockito.mock(Memtable.class, AdditionalAnswers.delegatesTo(current));
        Mockito.doReturn(0L).when(memtable).getOperations();

        assertEquals(cfs.decorateKey(Int32Type.instance.decompose(1)), firstKey(cfs, memtable));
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
