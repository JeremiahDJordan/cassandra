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
package org.apache.cassandra.index.sai.disk.v1.kdtree;

import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.index.sai.disk.oldlucene.MutablePointValues;
import org.apache.lucene.util.ByteBlockPool;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.apache.cassandra.index.sai.disk.oldlucene.MutablePointsReaderUtils;

public class BKDTreeRamBufferTest
{
    @Test
    public void shouldKeepInsertionOrder()
    {
        final BKDTreeRamBuffer buffer = new BKDTreeRamBuffer(1, Integer.BYTES);
        int currentValue = 202;
        for (int i = 0; i < 100; ++i)
        {
            byte[] scratch = new byte[Integer.BYTES];
            NumericUtils.intToSortableBytes(currentValue--, scratch, 0);
            buffer.addPackedValue(i, new BytesRef(scratch));
        }

        final MutablePointValues pointValues = buffer.asPointValues();

        for (int i = 0; i < 100; ++i)
        {
            // expect insertion order
            Assert.assertEquals(i, pointValues.getDocID(i));
            BytesRef ref = new BytesRef();
            pointValues.getValue(i, ref);
            Assert.assertEquals(202 - i, NumericUtils.sortableBytesToInt(ref.bytes, ref.offset));
        }
    }

    @Test
    public void shouldBeSortable()
    {
        final BKDTreeRamBuffer buffer = new BKDTreeRamBuffer(1, Integer.BYTES);
        int value = 301;
        for (int i = 0; i < 100; ++i)
        {
            byte[] scratch = new byte[Integer.BYTES];
            NumericUtils.intToSortableBytes(value--, scratch, 0);
            buffer.addPackedValue(i, new BytesRef(scratch));
        }

        final MutablePointValues pointValues = buffer.asPointValues();

        MutablePointsReaderUtils.sort(100, Integer.BYTES, pointValues, 0, Math.toIntExact(pointValues.size()));

        for (int i = 0; i < 100; ++i)
        {
            // expect reverse order after sorting
            Assert.assertEquals(99 - i, pointValues.getDocID(i));
            BytesRef ref = new BytesRef();
            pointValues.getValue(i, ref);
            Assert.assertEquals(202 + i, NumericUtils.sortableBytesToInt(ref.bytes, ref.offset));
        }
    }

    @Test
    public void shouldReturnValuesSpanningBlocks()
    {
        // the values that start 8 and 16 bytes before the end of the first two blocks
        int first = ByteBlockPool.BYTE_BLOCK_SIZE / 20;
        int second = 2 * ByteBlockPool.BYTE_BLOCK_SIZE / 20;
        BKDTreeRamBuffer buffer = new BKDTreeRamBuffer(1, 20);
        for (int i = 0; i <= second + 1; i++)
            buffer.addPackedValue(i, new BytesRef(packedValue(i)));

        MutablePointValues pointValues = buffer.asPointValues();
        BytesRef firstValue = new BytesRef();
        BytesRef secondValue = new BytesRef();
        // leaves an offset that the next value, in two blocks, must not keep
        pointValues.getValue(first - 1, firstValue);
        pointValues.getValue(first, firstValue);
        pointValues.getValue(second, secondValue);
        Assert.assertEquals(new BytesRef(packedValue(first)), firstValue);
        Assert.assertEquals(new BytesRef(packedValue(second)), secondValue);

        // a value in one block, read after one in two
        pointValues.getValue(second + 1, secondValue);
        Assert.assertEquals(new BytesRef(packedValue(second + 1)), secondValue);
        Assert.assertEquals(new BytesRef(packedValue(first)), firstValue);
    }

    private static byte[] packedValue(int i)
    {
        byte[] value = new byte[20];
        for (int offset = 0; offset < value.length; offset += Integer.BYTES)
            NumericUtils.intToSortableBytes(i + offset, value, offset);
        return value;
    }

    @Test
    public void testRequiresFlush()
    {
        int maxByteBlockPoolSize = BKDTreeRamBuffer.MAX_BLOCK_BYTE_POOL_SIZE;
        try
        {
            BKDTreeRamBuffer.MAX_BLOCK_BYTE_POOL_SIZE = 1024 * 1024 * 100;
            // primary behavior we're testing is that exceptions aren't thrown due to overflowing backing structures
            final BKDTreeRamBuffer buffer = new BKDTreeRamBuffer(1, Integer.BYTES);

            Assert.assertFalse(buffer.requiresFlush());
            for (int i = 0; i < Integer.MAX_VALUE; i++)
            {
                if (buffer.requiresFlush())
                    break;
                byte[] scratch = new byte[Integer.BYTES];
                NumericUtils.intToSortableBytes(i, scratch, 0);
                buffer.addPackedValue(i, new BytesRef(scratch));
            }
            // If we don't require a flush before MAX_VALUE, the implementation of BKDTreeRamBuffer has sufficiently
            // changed to warrant changes to the test.
            Assert.assertTrue(buffer.requiresFlush());
        }
        finally
        {
            BKDTreeRamBuffer.MAX_BLOCK_BYTE_POOL_SIZE = maxByteBlockPoolSize;
        }
    }
}
