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

package org.apache.cassandra.db.tries;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.tries.TrieUtil.RANGE_SERDE;
import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class RecordedRangeTrieTest
{
    @BeforeClass
    public static void setUp()
    {
        CassandraRelevantProperties.TRIE_DEBUG.setBoolean(true);
        // The on-disk readers pull in BufferPools, whose static initializer needs configuration.
        DatabaseDescriptor.toolInitialization();
    }

    @Test
    public void testRandomRanges() throws IOException
    {
        Random random = new Random(1);
        RecordedRangeTrie<TestRangeState> recorded = new RecordedRangeTrie<>(VERSION);
        for (int i = 0; i < 20_000; i++)
        {
            RangeTrie<TestRangeState> trie = randomTrie(random, 1 + random.nextInt(6));
            record(trie, recorded);
            assertTrue(recorded.isComplete());
            assertSameTrie(trie, recorded);
        }
    }

    @Test
    public void testManyRanges() throws IOException
    {
        Random random = new Random(2);
        RecordedRangeTrie<TestRangeState> recorded = new RecordedRangeTrie<>(VERSION);
        int complete = 0;
        for (int count = 100; count <= 25_600; count *= 2)
        {
            RangeTrie<TestRangeState> trie = adjacentRanges(random, count);
            record(trie, recorded);
            if (!recorded.isComplete())
                continue;
            ++complete;
            assertSameTrie(trie, recorded);
        }
        assertTrue(complete > 0);
        assertFalse(recorded.isComplete());
    }

    /// Ranges each of which ends where the next one starts.
    private static RangeTrie<TestRangeState> adjacentRanges(Random random, int count)
    {
        List<RangeTrie<TestRangeState>> ranges = new ArrayList<>();
        for (int i = 0; i < count; i++)
            ranges.add(RangeTrie.range(key(ByteBuffer.allocate(4).putInt(i).array()), true, key(ByteBuffer.allocate(4).putInt(i + 1).array()), false,
                                       VERSION, TestRangeState.covering(1 + 2 * random.nextInt(100) + i % 2)));
        return RangeTrie.merge(ranges, TestRangeState::combineCollection);
    }

    @Test
    public void testTooManyPositions()
    {
        RecordedRangeTrie<TestRangeState> recorded = new RecordedRangeTrie<>(VERSION);
        RangeTrie<TestRangeState> trie = RangeTrie.branch(key(new byte[1 << 15]), VERSION, TestRangeState.covering(1));
        record(trie, recorded);
        assertFalse(recorded.isComplete());

        trie = RangeTrie.branch(key(new byte[]{ 1 }), VERSION, TestRangeState.covering(1));
        record(trie, recorded);
        assertTrue(recorded.isComplete());
        assertEquals(positions(trie, Direction.FORWARD), positions(recorded, Direction.FORWARD));
    }

    private static void assertSameTrie(RangeTrie<TestRangeState> expected, RangeTrie<TestRangeState> actual) throws IOException
    {
        for (Direction direction : Direction.values())
            assertEquals(positions(expected, direction), positions(actual, direction));

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            long root = OnDiskTrieWriter.write(actual, RANGE_SERDE, out);
            RangeTrie<TestRangeState> written = OnDiskRangeTrie.open(out.asNewBuffer(), RANGE_SERDE, VERSION, root);
            for (Direction direction : Direction.values())
                assertEquals(positions(expected, direction), positions(written, direction));
        }
    }

    /// The positions with content. The walks of a merge in the two directions can differ in the ones without.
    private static List<String> positions(RangeTrie<TestRangeState> trie, Direction direction)
    {
        List<String> positions = new ArrayList<>();
        try (RangeCursor<TestRangeState> cursor = trie.cursor(direction))
        {
            for (long position = cursor.encodedPosition(); !Cursor.isExhausted(position); position = cursor.advance())
            {
                TestRangeState content = cursor.content();
                if (content != null)
                    positions.add(Cursor.toString(position & ~Cursor.FLAGS_MASK) + ' '
                                  + toString(content.precedingState(Direction.FORWARD)) + ' ' + toString(content.succedingState(Direction.FORWARD)));
            }
        }
        return positions;
    }

    private static String toString(TestRangeState state)
    {
        return state == null ? "-" : state.toStringNoPosition();
    }

    private static void record(RangeTrie<TestRangeState> trie, RecordedRangeTrie<TestRangeState> recorded)
    {
        recorded.clear();
        try (RangeCursor<TestRangeState> cursor = trie.cursor(Direction.FORWARD))
        {
            long position = cursor.encodedPosition();
            recorded.add(cursor, position);
            while (!Cursor.isExhausted(position))
            {
                position = cursor.advance();
                recorded.add(cursor, position);
            }
        }
    }

    private static RangeTrie<TestRangeState> randomTrie(Random random, int count)
    {
        RangeTrie<TestRangeState> trie = null;
        for (int i = 0; i < count; i++)
        {
            TestRangeState state = TestRangeState.covering(1 + random.nextInt(5));
            RangeTrie<TestRangeState> next;
            if (random.nextInt(3) == 0)
            {
                next = RangeTrie.branch(key(randomBytes(random)), VERSION, state);
            }
            else
            {
                byte[] a = randomBytes(random);
                byte[] b = randomBytes(random);
                boolean isOrdered = Arrays.compareUnsigned(a, b) <= 0;
                next = RangeTrie.range(key(isOrdered ? a : b), true, key(isOrdered ? b : a), true, VERSION, state);
            }
            trie = trie == null ? next : trie.mergeWith(next, TestRangeState::combine);
        }
        return trie;
    }

    private static byte[] randomBytes(Random random)
    {
        byte[] bytes = new byte[random.nextInt(5)];
        for (int i = 0; i < bytes.length; i++)
            bytes[i] = (byte) (random.nextInt(4) * 85);
        return bytes;
    }

    private static ByteComparable key(byte[] bytes)
    {
        return ByteComparable.preencoded(VERSION, bytes);
    }
}
