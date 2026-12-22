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

package org.apache.cassandra.io.sstable.format.trie;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.io.util.ByteBufferRebufferer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.SequentialWriterOption;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class TrieTablePartitionIndexTest
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testLookups() throws Exception
    {
        testLookups(Murmur3Partitioner.instance, 1);
        testLookups(Murmur3Partitioner.instance, 20_000);
        // Keys with long prefixes in common.
        testLookups(ByteOrderedPartitioner.instance, 1);
        testLookups(ByteOrderedPartitioner.instance, 20_000);
    }

    private void testLookups(IPartitioner partitioner, int count) throws Exception
    {
        List<DecoratedKey> all = randomKeys(partitioner, 2 * count, new Random(count));
        List<DecoratedKey> present = new ArrayList<>();
        List<DecoratedKey> absent = new ArrayList<>();
        for (int i = 0; i < all.size(); ++i)
            (i % 2 == 0 ? present : absent).add(all.get(i));

        File file = FileUtils.createTempFile("Partitions", ".db");
        long root;
        try (SequentialWriter out = new SequentialWriter(file, SequentialWriterOption.newBuilder().finishOnClose(true).build());
             TrieTablePartitionIndex.Writer writer = new TrieTablePartitionIndex.Writer(out, 128))
        {
            for (int i = 0; i < present.size(); ++i)
            {
                // Entries dropped after a mark leave nothing behind.
                if (i % 1000 == 7)
                {
                    TrieTablePartitionIndex.Mark mark = writer.mark();
                    writer.add(present.get(i), 1, i);
                    writer.add(absent.get(i), 2, i + 1);
                    writer.resetAndTruncate(mark);
                }
                writer.add(present.get(i), position(i), position(i) - 1);
                // An index opened early has all the entries added so far.
                if (i % 5000 == 4999)
                {
                    try (DataOutputBuffer tail = new DataOutputBuffer())
                    {
                        long earlyRoot = writer.writeTail(tail);
                        byte[] flushed = Files.readAllBytes(file.toPath());
                        assertEquals(writer.flushedPosition(), flushed.length);
                        ByteBuffer index = ByteBuffer.allocate(flushed.length + tail.getLength()).put(flushed).put(tail.asNewBuffer()).flip();
                        check(index, earlyRoot, present.subList(0, i + 1), absent);
                    }
                }
            }
            root = writer.complete(TrieTableFooter.builder().keys(present.get(0).getKey(), present.get(present.size() - 1).getKey())).rootPosition;
        }
        check(ByteBuffer.wrap(Files.readAllBytes(file.toPath())), root, present, absent);
        assertTrue(file.length() + " bytes for " + count, count < 1000 || file.length() < 16L * count);
        file.delete();
    }

    private static void check(ByteBuffer index, long root, List<DecoratedKey> present, List<DecoratedKey> absent)
    {
        OnDiskTrie<TrieTablePartitionIndex.Entry> trie = TrieTablePartitionIndex.openTrie(new ByteBufferRebufferer(index), root);
        int i = 0;
        for (TrieTablePartitionIndex.Entry entry : trie.values(Direction.FORWARD))
            assertEquals(position(i++), entry.root);
        assertEquals(present.size(), i);
        for (i = 0; i < present.size(); ++i)
            assertEquals(position(i), TrieTablePartitionIndex.find(trie, present.get(i)));
        // A key that is not there can lead to the entry of another, but rarely does.
        int found = 0;
        for (DecoratedKey key : absent)
        {
            if (TrieTablePartitionIndex.find(trie, key) >= 0)
                ++found;
        }
        assertTrue(found + " of " + absent.size(), found <= 5 + absent.size() / 64);
    }

    /// Positions whose lengths differ.
    private static long position(int i)
    {
        return 1 + (long) i * i * i;
    }

    private static List<DecoratedKey> randomKeys(IPartitioner partitioner, int count, Random random)
    {
        TreeSet<DecoratedKey> keys = new TreeSet<>();
        while (keys.size() < count)
        {
            byte[] key = new byte[1 + random.nextInt(40)];
            for (int i = 0; i < key.length; ++i)
                key[i] = (byte) (random.nextInt(8) == 0 ? random.nextInt(4) : 0);
            keys.add(partitioner.decorateKey(ByteBuffer.wrap(key)));
        }
        List<DecoratedKey> list = new ArrayList<>(keys);
        assertEquals(Collections.min(list), list.get(0));
        return list;
    }
}
