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

package org.apache.cassandra.index.json.search;

import java.io.IOException;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;

public class NarrowSearchTest
{
    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private static final class CountedKeys implements RowKey.Source
    {
        private final long expected;
        private int left;

        private CountedKeys(long expected, int keys)
        {
            this.expected = expected;
            this.left = keys;
        }

        @Override
        public long expected()
        {
            return expected;
        }

        @Override
        public RowKey next()
        {
            return left-- > 0 ? RowKey.of(Murmur3Partitioner.instance.decorateKey(ByteBufferUtil.bytes(left))) : null;
        }

        @Override
        public void close()
        {
        }
    }

    private static int fewRows(int nodes, long expected, int keys) throws IOException
    {
        StatisticsSum sum = new StatisticsSum();
        for (int i = 0; i < nodes; i++)
            sum.add(answer(expected, keys));
        return NarrowSearch.fewRows(sum.get());
    }

    private static StatisticsAnswer answer(long expected, int keys) throws IOException
    {
        return new StatisticsAnswer(0, NarrowSearch.countRows(new CountedKeys(expected, keys)), null, null);
    }

    @Test
    public void testNodesCountTheRowsOfAFilter() throws IOException
    {
        assertEquals(40, NarrowSearch.countRows(new CountedKeys(1000, 40)));
        assertEquals(1000, NarrowSearch.countRows(new CountedKeys(10_000, 1000)));
        // rows that match one of several conditions can be counted twice, and those that match none are fewer then
        assertEquals(1001, NarrowSearch.countRows(new CountedKeys(1, 6000)));
        assertEquals(10_001, NarrowSearch.countRows(new CountedKeys(10_001, 40)));
    }

    @Test
    public void testFewRowsOfManyNodes() throws IOException
    {
        assertEquals(40, fewRows(11, 1000, 40));
        assertEquals(NarrowSearch.NOT_FEW, fewRows(11, 1000, 1000));
        assertEquals(NarrowSearch.NOT_FEW, fewRows(1, 1, 6000));

        // 6,000 rows, of which each is on three nodes and counts once
        StatisticsSum sum = new StatisticsSum();
        for (int i = 0; i < 21; i++)
        {
            if (i < 7)
                sum.add(answer(900, i < 6 ? 900 : 600));
            else
                sum.addUnknownWords(answer(900, i % 7 < 6 ? 900 : 600));
        }
        assertEquals(900, NarrowSearch.fewRows(sum.get()));
        // one that has more than a node may read is enough
        sum.addUnknownWords(answer(1001, 1001));
        assertEquals(NarrowSearch.NOT_FEW, NarrowSearch.fewRows(sum.get()));
    }
}
