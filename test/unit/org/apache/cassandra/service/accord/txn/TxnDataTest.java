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
package org.apache.cassandra.service.accord.txn;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.junit.Test;

import accord.primitives.Ranges;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.accord.TokenRange;

import static org.apache.cassandra.service.accord.txn.TxnData.TxnDataNameKind.AUTO_READ;
import static org.apache.cassandra.service.accord.txn.TxnData.TxnDataNameKind.USER;
import static org.apache.cassandra.service.accord.txn.TxnData.txnDataName;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;

public class TxnDataTest
{
    static
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private static final TableMetadata TABLE = TableMetadata.builder("ks", "tbl")
                                                            .partitioner(Murmur3Partitioner.instance)
                                                            .addPartitionKeyColumn("k", Int32Type.instance)
                                                            .build();

    @Test
    public void testDataWithoutRanges()
    {
        for (TxnData.TxnDataNameKind kind : Arrays.asList(USER, AUTO_READ))
        {
            for (int removed = 0; removed < 4; removed++)
            {
                TxnData data = new TxnData();
                for (int k = 0; k < 4; k++)
                    data.put(txnDataName(kind, k), new TxnDataKeyValue(EmptyIterators.row(TABLE, key(k), false)));

                TxnData result = (TxnData) data.without(rangeOf(removed));
                assertEquals(3, result.size());
                for (int k = 0; k < 4; k++)
                {
                    int name = txnDataName(kind, k);
                    assertSame(k == removed ? null : data.get(name), result.get(name));
                }
                assertSame(data, data.without(rangeOf(5)));
                assertSame(data, data.without(Ranges.EMPTY));
            }
        }
    }

    @Test
    public void testRangeValueWithoutRanges()
    {
        for (List<Integer> keys : Arrays.asList(Arrays.asList(0), Arrays.asList(0, 1, 2), Arrays.asList(2, 1, 0)))
        {
            TxnDataRangeValue value = new TxnDataRangeValue();
            for (int k : keys)
                value.add(new FilteredPartition(EmptyIterators.row(TABLE, key(k), false)));

            assertSame(value, value.without(rangeOf(5)));
            for (int removed : keys)
            {
                TxnDataRangeValue result = (TxnDataRangeValue) value.without(rangeOf(removed));
                if (keys.size() == 1)
                {
                    assertNull(result);
                    continue;
                }
                List<DecoratedKey> expected = new ArrayList<>();
                for (int k : keys)
                {
                    if (k != removed)
                        expected.add(key(k));
                }
                List<DecoratedKey> actual = new ArrayList<>();
                for (FilteredPartition partition : result)
                    actual.add(partition.partitionKey());
                assertEquals(expected, actual);
            }
        }
    }

    /**
     * One replica could only answer for a part of the range, and the other one for all of it
     */
    @Test
    public void testRangeValuesWithSamePartitions()
    {
        TxnDataRangeValue value = rangeValue(2, 1).merge(rangeValue(0, 1, 2, 3));
        List<DecoratedKey> actual = new ArrayList<>();
        try (PartitionIterator partitions = value.toPartitionIterator(false).get())
        {
            while (partitions.hasNext())
            {
                try (RowIterator partition = partitions.next())
                {
                    actual.add(partition.partitionKey());
                }
            }
        }
        List<DecoratedKey> expected = new ArrayList<>(Arrays.asList(key(0), key(1), key(2), key(3)));
        Collections.sort(expected);
        assertEquals(expected, actual);
    }

    private static TxnDataRangeValue rangeValue(int... keys)
    {
        TxnDataRangeValue value = new TxnDataRangeValue();
        for (int k : keys)
            value.add(new FilteredPartition(EmptyIterators.row(TABLE, key(k), false)));
        return value;
    }

    private static DecoratedKey key(int k)
    {
        return TABLE.partitioner.decorateKey(Int32Type.instance.decompose(k));
    }

    private static Ranges rangeOf(int k)
    {
        Token token = key(k).getToken();
        return Ranges.of(TokenRange.create(TABLE.id, new Murmur3Partitioner.LongToken(token.getLongValue() - 1), token));
    }
}
