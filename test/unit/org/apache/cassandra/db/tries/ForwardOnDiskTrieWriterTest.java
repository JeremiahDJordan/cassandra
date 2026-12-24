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
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.PooledDirectDataOutputBuffer;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.memory.BufferPools;

import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

@RunWith(Parameterized.class)
public class ForwardOnDiskTrieWriterTest
{
    @Parameterized.Parameters(name = "compact={0}")
    public static Collection<Object[]> parameters()
    {
        return Arrays.asList(new Object[]{ false }, new Object[]{ true });
    }

    private static boolean isCompact;

    public ForwardOnDiskTrieWriterTest(boolean isCompact)
    {
        ForwardOnDiskTrieWriterTest.isCompact = isCompact;
    }

    private static final OnDiskTrieWriter.DataSerializer<byte[]> SERIALIZER = new OnDiskTrieWriter.DataSerializer<>()
    {
        @Override
        public void serialize(DataOutputPlus out, byte[] value) throws IOException
        {
            out.write(value);
        }

        @Override
        public boolean isCompact()
        {
            return isCompact;
        }

        @Override
        public boolean serializeLeaf(DataOutputPlus out, byte[] value) throws IOException
        {
            boolean omitsByte = value.length > 0 && value[0] == OnDiskCompactNodes.OMITTED_BYTE;
            out.write(value, omitsByte ? 1 : 0, value.length - (omitsByte ? 1 : 0));
            return omitsByte;
        }
    };
    private static final OnDiskCursor.DataDeserializer<byte[]> DESERIALIZER = new OnDiskCursor.DataDeserializer<>()
    {
        @Override
        public byte[] deserialize(DataInputPlus in, int length) throws IOException
        {
            byte[] value = new byte[length];
            in.readFully(value);
            return value;
        }

        @Override
        public boolean isCompact()
        {
            return isCompact;
        }

        @Override
        public byte[] deserialize(int first, DataInputPlus in, int length) throws IOException
        {
            byte[] value = new byte[length + 1];
            value[0] = (byte) first;
            in.readFully(value, 1, length);
            return value;
        }
    };

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.toolInitialization();
    }

    @Test
    public void testEmpty() throws Exception
    {
        try (DataOutputBuffer out = new DataOutputBuffer();
             ForwardOnDiskTrieWriter<byte[]> writer = new ForwardOnDiskTrieWriter<>(out, SERIALIZER))
        {
            assertEquals(0, writer.finish());
            assertEquals(0, out.getLength());
        }
    }

    @Test
    public void testSingleEntries() throws Exception
    {
        checkRoundTrip(entries(new byte[0], value(1, 3)), false);
        checkRoundTrip(entries(bytes(0x10), value(2, 1)), false);
        checkRoundTrip(entries(bytes(0x10, 0x20, 0x30), value(3, 100)), true);
    }

    @Test
    public void testEmptyKeyAndPrefixes() throws Exception
    {
        TreeMap<byte[], byte[]> entries = entries(new byte[0], value(1, 2),
                                                  bytes(0x01), value(2, 70),
                                                  bytes(0x01, 0x02), value(3, 1),
                                                  bytes(0x01, 0x02, 0x03, 0x04), value(4, 64),
                                                  bytes(0x01, 0x03), value(5, 63),
                                                  bytes(0xFF), value(6, 5));
        checkRoundTrip(entries, false);
        checkRoundTrip(entries, true);
    }

    /// Every third prefix gets its entries as a branch written separately, between prefixes whose entries are added.
    @Test
    public void testBranchesBetweenEntries() throws Exception
    {
        for (boolean rootContent : new boolean[]{ false, true })
        {
            TreeMap<byte[], byte[]> expected = new TreeMap<>(Arrays::compareUnsigned);
            byte[] trieBytes;
            long root;
            try (DataOutputBuffer out = new DataOutputBuffer();
                 ForwardOnDiskTrieWriter<byte[]> writer = new ForwardOnDiskTrieWriter<>(out, SERIALIZER))
            {
                for (int i = 0; i < 100; ++i)
                {
                    byte[] prefix = bytes(i / 20, 0x77, i);
                    TreeMap<byte[], byte[]> entries = entries(bytes(0x01, i), value(i, 1 + i % 90), bytes(0x03), value(-i, 5));
                    byte[] prefixValue = value(1000 + i, 3);
                    if (i % 3 == 0)
                    {
                        ForwardOnDiskTrieWriter.BranchWriter children = o -> {
                            try (ForwardOnDiskTrieWriter<byte[]> nested = new ForwardOnDiskTrieWriter<>(o, SERIALIZER))
                            {
                                for (Map.Entry<byte[], byte[]> e : entries.entrySet())
                                    nested.addLeaf(e.getKey(), e.getKey().length, e.getValue());
                                nested.finish();
                            }
                        };
                        if (rootContent)
                            writer.addBranch(prefix, prefix.length, ByteBuffer.wrap(prefixValue), children);
                        else
                            writer.addBranch(prefix, prefix.length, children);
                    }
                    addPrefixed(expected, prefix, entries);
                    if (rootContent)
                        expected.put(prefix, prefixValue);
                    if (i % 3 == 0)
                        continue;
                    if (rootContent)
                        writer.add(prefix, prefix.length, prefixValue);
                    TreeMap<byte[], byte[]> prefixed = new TreeMap<>(Arrays::compareUnsigned);
                    addPrefixed(prefixed, prefix, entries);
                    for (Map.Entry<byte[], byte[]> e : prefixed.entrySet())
                        writer.addLeaf(e.getKey(), e.getKey().length, e.getValue());
                }
                root = writer.finish();
                trieBytes = out.toByteArray();
            }
            checkEntries(trieBytes, root, expected);
        }
    }

    @Test
    public void testBranchesCopiedFromTries() throws Exception
    {
        for (int seed = 0; seed < 30; ++seed)
        {
            Random rand = new Random(seed);
            TreeMap<byte[], byte[]> entries = new TreeMap<>(Arrays::compareUnsigned);
            int alphabet = 1 + rand.nextInt(seed % 3 == 0 ? 256 : 6);
            for (int i = 1 + rand.nextInt(200); i > 0; --i)
            {
                byte[] key = new byte[rand.nextInt(6)];
                for (int j = 0; j < key.length; ++j)
                    key[j] = (byte) rand.nextInt(alphabet);
                entries.put(key, value(rand.nextInt(), 1 + rand.nextInt(80)));
            }
            for (Direction direction : Direction.values())
            {
                try (DataOutputBuffer out = new DataOutputBuffer();
                     ForwardOnDiskTrieWriter<byte[]> writer = new ForwardOnDiskTrieWriter<>(out, SERIALIZER, direction))
                {
                    for (Map.Entry<byte[], byte[]> e : (direction.isForward() ? entries : entries.descendingMap()).entrySet())
                        writer.add(e.getKey(), e.getKey().length, e.getValue());
                    long root = writer.finish();
                    checkCopiedBranches(out.toByteArray(), root, entries);
                }
            }
        }
    }

    /// Checks that the bytes of the branch below each entry are a trie of their own.
    private static void checkCopiedBranches(byte[] trieBytes, long root, TreeMap<byte[], byte[]> entries)
    {
        TriePathReconstructor path = new TriePathReconstructor();
        try (OnDiskCursor<byte[]> cursor = (OnDiskCursor<byte[]>) OnDiskTrie.open(ByteBuffer.wrap(trieBytes), DESERIALIZER, VERSION, false, root).cursor(Direction.FORWARD))
        {
            byte[] content = cursor.content() != null ? cursor.content() : cursor.advanceToContent(path);
            for (; content != null; content = cursor.advanceToContent(path))
            {
                byte[] prefix = Arrays.copyOf(path.keyBytes, path.keyPos);
                if (cursor.isAtLeafWithPath())
                    continue;
                TreeMap<byte[], byte[]> branch = new TreeMap<>(Arrays::compareUnsigned);
                for (Map.Entry<byte[], byte[]> e : entries.tailMap(prefix, true).entrySet())
                {
                    byte[] key = e.getKey();
                    if (key.length < prefix.length || !Arrays.equals(prefix, 0, prefix.length, key, 0, prefix.length))
                        break;
                    branch.put(Arrays.copyOfRange(key, prefix.length, key.length), e.getValue());
                }
                byte[] copy = Arrays.copyOfRange(trieBytes, (int) cursor.currentBranchStart(), (int) cursor.currentNodePosition());
                checkEntries(copy, copy.length, branch);
            }
        }
    }

    @Test
    public void testDenseNode() throws Exception
    {
        TreeMap<byte[], byte[]> entries = new TreeMap<>(Arrays::compareUnsigned);
        Random rand = new Random(1);
        for (int i = 0; i < 256; ++i)
        {
            entries.put(bytes(0x42, i), value(rand.nextInt(), 1 + rand.nextInt(80)));
            if (i % 7 == 0)
                entries.put(bytes(0x42, i, 0x00, i), value(rand.nextInt(), 1 + rand.nextInt(80)));
        }
        checkRoundTrip(entries, false);
        checkRoundTrip(entries, true);
    }

    @Test
    public void testRandomTries() throws Exception
    {
        for (int seed = 0; seed < 40; ++seed)
        {
            Random rand = new Random(seed);
            TreeMap<byte[], byte[]> entries = new TreeMap<>(Arrays::compareUnsigned);
            int alphabet = 1 + rand.nextInt(seed % 3 == 0 ? 256 : 6);
            int maxLength = seed % 4 == 0 ? 300 : 12;
            int count = 1 + rand.nextInt(seed % 5 == 0 ? 3000 : 200);
            for (int i = 0; i < count; ++i)
            {
                byte[] key = new byte[rand.nextInt(maxLength + 1)];
                for (int j = 0; j < key.length; ++j)
                    key[j] = (byte) (j < 70 && seed % 4 == 0 ? 0x33 : rand.nextInt(alphabet));
                entries.put(key, value(rand.nextInt(), 1 + rand.nextInt(150)));
            }
            checkRoundTrip(entries, seed % 2 == 1);
        }
    }

    /// Leaves with paths of any length and end, and content of any length that starts with the byte that can be left out or not.
    @Test
    public void testLeafPathsAndContent() throws Exception
    {
        int[] ends = { 0x38, 0x0038, 0x3800, 0x3838, 0x0000, 0x4142 };
        int[] pathLengths = { 0, 1, 2, 3, 6, 7, 8, 9, 10, 12, 30, 31, 32, 33, 64, 65, 254, 255, 256, 257, 258, 511, 512, 513, 800 };
        int[] contentLengths = { 0, 1, 2, 14, 15, 16, 17, 62, 63, 64, 65, 127, 128, 129, 300, 20000 };
        TreeMap<byte[], byte[]> entries = new TreeMap<>(Arrays::compareUnsigned);
        int first = 0;
        for (int i = 0; i < pathLengths.length; ++i)
        {
            for (int j = 0; j < contentLengths.length; ++j)
            {
                int end = ends[(i + j) % ends.length];
                byte[] key = value(i * 100 + j, 2 + pathLengths[i]);
                key[0] = (byte) (first / 200);
                key[1] = (byte) (first++ % 200);
                key[key.length - 1] = (byte) end;
                if (key.length > 3 && end != 0x38)
                    key[key.length - 2] = (byte) (end >> 8);
                byte[] content = value(j, contentLengths[j]);
                if (content.length > 0 && (i + j) % 3 != 0)
                    content[0] = OnDiskCompactNodes.OMITTED_BYTE;
                entries.put(key, content);
            }
        }
        checkForwardLeafRoundTrip(entries, false);
        checkForwardLeafRoundTrip(entries, true);
        checkReverseRoundTrip(entries, false);
        checkReverseRoundTrip(entries, true);
        checkRoundTrip(entries, false);
        // a single leaf, whose path is that of the root
        for (Map.Entry<byte[], byte[]> entry : entries.entrySet())
            checkForwardLeafRoundTrip(entries(entry.getKey(), entry.getValue()), false);
    }

    /// Content of any length above children.
    @Test
    public void testPrefixContent() throws Exception
    {
        TreeMap<byte[], byte[]> entries = new TreeMap<>(Arrays::compareUnsigned);
        for (int length = 0; length < 140; ++length)
        {
            entries.put(bytes(0x10, length), value(length, length));
            entries.put(bytes(0x10, length, 0x40), value(length, 3));
            entries.put(bytes(0x20, length), bytes(0x05));
            if (length % 5 == 0)
                continue;
            entries.put(bytes(0x20, length, length % 5 == 1 ? 0x41 : 0x40, 0x01, 0x38), value(length, length % 7));
            if (length % 5 > 2)
                entries.put(bytes(0x20, length, length % 5 == 3 ? 0x41 : 0x40, 0x02), value(-length, 4));
        }
        for (boolean useRaw : new boolean[]{ false, true })
        {
            checkForwardLeafRoundTrip(entries, useRaw);
            checkReverseRoundTrip(entries, useRaw);
            checkRoundTrip(entries, useRaw);
        }
    }

    /// The examples of compact nodes in OnDiskTrie.md.
    @Test
    public void testDocumentedCompactNodes() throws Exception
    {
        Assume.assumeTrue(isCompact);
        // a leaf
        assertWrites("626c7565046c6f7247", entries(bytes(0x6C, 0x6F, 0x72, 0x00, 0x38), bytes(0x48, 0x62, 0x6C, 0x75, 0x65)));
        // a sparse node with children of 4, 9 and 5 bytes
        assertWrites("00000003" + "0000000000000000" + "08" + "00000000" + "04" + "0509636261a1",
                     entries(bytes('a'), new byte[3], bytes('b'), new byte[8], bytes('c'), new byte[4]));
    }

    private static void assertWrites(String expected, TreeMap<byte[], byte[]> entries) throws Exception
    {
        try (DataOutputBuffer out = new DataOutputBuffer();
             ForwardOnDiskTrieWriter<byte[]> writer = new ForwardOnDiskTrieWriter<>(out, SERIALIZER))
        {
            for (Map.Entry<byte[], byte[]> e : entries.entrySet())
            {
                if (e.getKey().length > 0)
                    writer.addLeaf(e.getKey(), e.getKey().length, e.getValue());
                else
                    writer.add(e.getKey(), 0, e.getValue());
            }
            long root = writer.finish();
            assertEquals(expected, Hex.bytesToHex(out.toByteArray()));
            checkEntries(out.toByteArray(), root, entries);
        }
    }

    /// Skips and tails that stop inside the paths of leaves and chains.
    @Test
    public void testSkipsInsidePaths() throws Exception
    {
        TreeMap<byte[], byte[]> entries = new TreeMap<>(Arrays::compareUnsigned);
        Random rand = new Random(7);
        for (int i = 0; i < 60; ++i)
        {
            byte[] key = new byte[2 + rand.nextInt(i % 10 == 0 ? 60 : 12)];
            for (int j = 0; j < key.length; ++j)
                key[j] = (byte) (j < 2 ? 0x40 + rand.nextInt(4) : rand.nextInt(3) * 0x1C);
            if (key.length > 4 && i % 2 == 0)
            {
                key[key.length - 2] = 0;
                key[key.length - 1] = 0x38;
            }
            byte[] content = value(i, rand.nextInt(20));
            if (content.length > 0 && i % 3 != 0)
                content[0] = OnDiskCompactNodes.OMITTED_BYTE;
            entries.put(key, content);
        }
        InMemoryTrie<byte[]> expected = InMemoryTrie.shortLived(VERSION);
        for (Map.Entry<byte[], byte[]> e : entries.entrySet())
            expected.putSingleton(ByteComparable.preencoded(VERSION, e.getKey()), e.getValue(), (x, y) -> y);
        try (DataOutputBuffer out = new DataOutputBuffer();
             ForwardOnDiskTrieWriter<byte[]> writer = new ForwardOnDiskTrieWriter<>(out, SERIALIZER))
        {
            for (Map.Entry<byte[], byte[]> e : entries.entrySet())
                writer.add(e.getKey(), e.getKey().length, e.getValue());
            long root = writer.finish();
            OnDiskTrie<byte[]> trie = OnDiskTrie.open(ByteBuffer.wrap(out.toByteArray()), DESERIALIZER, VERSION, false, root);
            for (Map.Entry<byte[], byte[]> entry : entries.entrySet())
            {
                byte[] key = entry.getKey();
                for (int length = 0; length <= key.length; ++length)
                {
                    ByteComparable prefix = ByteComparable.preencoded(VERSION, Arrays.copyOf(key, length));
                    for (Direction direction : Direction.values())
                    {
                        assertSameEntries(expected.tailTrie(prefix), trie.tailTrie(prefix), direction);
                        assertSameEntries(expected.subtrie(prefix, null), trie.subtrie(prefix, null), direction);
                        assertSameEntries(expected.subtrie(null, prefix), trie.subtrie(null, prefix), direction);
                    }
                    byte[] other = Arrays.copyOf(key, length + 1);
                    other[length] = (byte) rand.nextInt(256);
                    ByteComparable bound = ByteComparable.preencoded(VERSION, other);
                    assertSameEntries(expected.subtrie(bound, null), trie.subtrie(bound, null), Direction.FORWARD);
                    assertSameEntries(expected.subtrie(null, bound), trie.subtrie(null, bound), Direction.REVERSE);
                    assertArrayEquals(expected.get(bound), trie.get(bound));
                }
                assertArrayEquals(entry.getValue(), trie.get(ByteComparable.preencoded(VERSION, key)));
            }
        }
    }

    private static void assertSameEntries(Trie<byte[]> expected, Trie<byte[]> actual, Direction direction)
    {
        assertEntries(expected.entrySet(direction), actual.entrySet(direction), -1);
    }

    /// The serializer gives a prefix the number of entries written below it as its content.
    @Test
    public void testContentSerializedAfterItsBranch() throws Exception
    {
        OnDiskTrieWriter.DataSerializer<byte[]> counting = new OnDiskTrieWriter.DataSerializer<>()
        {
            private int count;

            @Override
            public boolean isCompact()
            {
                return isCompact;
            }

            @Override
            public boolean startBranch(byte[] value)
            {
                count = 0;
                return value.length == 0;
            }

            @Override
            public void serialize(DataOutputPlus out, byte[] value) throws IOException
            {
                if (value.length == 0)
                    out.writeByte(count);
                else
                    out.write(value);
                ++count;
            }
        };
        TreeMap<byte[], byte[]> expected = new TreeMap<>(Arrays::compareUnsigned);
        try (DataOutputBuffer out = new DataOutputBuffer();
             ForwardOnDiskTrieWriter<byte[]> writer = new ForwardOnDiskTrieWriter<>(out, counting))
        {
            for (int i = 0; i < 20; ++i)
            {
                byte[] prefix = bytes(0x10, i);
                writer.add(prefix, prefix.length, new byte[0]);
                expected.put(prefix, new byte[]{ (byte) (i % 4) });
                for (int j = 0; j < i % 4; ++j)
                {
                    byte[] key = bytes(0x10, i, 0x20, j);
                    writer.addLeaf(key, key.length, value(i + j, 3));
                    expected.put(key, value(i + j, 3));
                }
            }
            long root = writer.finish();
            checkEntries(out.toByteArray(), root, expected);
        }
    }

    @Test
    public void testRejectsKeysOutOfOrder() throws Exception
    {
        try (DataOutputBuffer out = new DataOutputBuffer();
             ForwardOnDiskTrieWriter<byte[]> writer = new ForwardOnDiskTrieWriter<>(out, SERIALIZER))
        {
            byte[] key = bytes(0x10, 0x20);
            writer.add(key, key.length, value(1, 1));
            assertThrows(IllegalArgumentException.class, () -> writer.add(key, key.length, value(2, 1)));
            assertThrows(IllegalArgumentException.class, () -> writer.add(key, 1, value(3, 1)));
            byte[] smaller = bytes(0x10, 0x1F, 0x40);
            assertThrows(IllegalArgumentException.class, () -> writer.add(smaller, smaller.length, value(4, 1)));
        }
    }

    @Test
    public void testPooledDirectBufferRoundTripAndZeroLeak() throws Exception
    {
        long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
        TreeMap<byte[], byte[]> entries = new TreeMap<>(Arrays::compareUnsigned);
        Random rand = new Random(7);
        for (int i = 0; i < 400; ++i)
            entries.put(bytes((i >> 8) & 0xFF, i & 0xFF), value(rand.nextInt(), 256));

        for (int iter = 0; iter < 5; ++iter)
        {
            ByteBuffer direct;
            long root;
            try (PooledDirectDataOutputBuffer out = new PooledDirectDataOutputBuffer(256);
                 ForwardOnDiskTrieWriter<byte[]> writer = new ForwardOnDiskTrieWriter<>(out, SERIALIZER))
            {
                for (Map.Entry<byte[], byte[]> e : entries.entrySet())
                    writer.add(e.getKey(), e.getKey().length, e.getValue());
                root = writer.finish();
                direct = out.detach();
            }
            try
            {
                assertEquals(direct.remaining(), root);
                OnDiskTrie<byte[]> trie = OnDiskTrie.open(direct.duplicate(), DESERIALIZER, VERSION, false, root);
                int count = 0;
                for (Map.Entry<ByteComparable.Preencoded, byte[]> ignored : trie.entrySet(Direction.FORWARD))
                    count++;
                assertEquals(entries.size(), count);
            }
            finally
            {
                BufferPools.forNetworking().put(direct);
            }
        }
        assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
    }

    /// Writes `entries` in order, half of them with [ForwardOnDiskTrieWriter#addRaw] when `useRaw`, and checks that
    /// the result passes the validator and reads back in both directions as an in-memory trie of the same entries.
    private static void checkRoundTrip(TreeMap<byte[], byte[]> entries, boolean useRaw) throws Exception
    {
        byte[] trieBytes;
        long root;
        try (DataOutputBuffer out = new DataOutputBuffer();
             ForwardOnDiskTrieWriter<byte[]> writer = new ForwardOnDiskTrieWriter<>(out, SERIALIZER))
        {
            int i = 0;
            for (Map.Entry<byte[], byte[]> e : entries.entrySet())
            {
                byte[] key = Arrays.copyOf(e.getKey(), e.getKey().length + (i % 3));
                if (useRaw && i % 2 == 0)
                {
                    ByteBuffer raw = ByteBuffer.allocateDirect(e.getValue().length + 5);
                    raw.position(5);
                    raw.put(e.getValue());
                    writer.addRaw(key, e.getKey().length, raw, 5, e.getValue().length);
                }
                else
                {
                    writer.add(key, e.getKey().length, e.getValue());
                }
                ++i;
            }
            root = writer.finish();
            trieBytes = out.toByteArray();
        }
        assertEquals(trieBytes.length, root);

        OnDiskTrie<byte[]> trie = OnDiskTrie.open(ByteBuffer.wrap(trieBytes), DESERIALIZER, VERSION, false, root);
        InMemoryTrie<byte[]> expected = InMemoryTrie.shortLived(VERSION);
        for (Map.Entry<byte[], byte[]> e : entries.entrySet())
            expected.putSingleton(ByteComparable.preencoded(VERSION, e.getKey()), e.getValue(), (x, y) -> y);
        assertEntries(expected.entrySet(Direction.FORWARD), trie.entrySet(Direction.FORWARD), entries.size());
        assertEntries(expected.entrySet(Direction.REVERSE), trie.entrySet(Direction.REVERSE), entries.size());
    }

    private static void assertEntries(Iterable<Map.Entry<ByteComparable.Preencoded, byte[]>> expected,
                                      Iterable<Map.Entry<ByteComparable.Preencoded, byte[]>> actual,
                                      int count)
    {
        List<String> expectedEntries = new ArrayList<>();
        for (Map.Entry<ByteComparable.Preencoded, byte[]> e : expected)
            expectedEntries.add(Hex.bytesToHex(e.getKey().asByteComparableArray(VERSION)) + '=' + Hex.bytesToHex(e.getValue()));
        List<String> actualEntries = new ArrayList<>();
        for (Map.Entry<ByteComparable.Preencoded, byte[]> e : actual)
            actualEntries.add(Hex.bytesToHex(e.getKey().asByteComparableArray(VERSION)) + '=' + Hex.bytesToHex(e.getValue()));
        assertEquals(expectedEntries, actualEntries);
        if (count >= 0)
            assertEquals(count, expectedEntries.size());
    }

    @Test
    public void testReverseDirectionAndLeafMethods() throws Exception
    {
        TreeMap<byte[], byte[]> entries = entries(new byte[0], value(1, 2),
                                                  bytes(0x01), value(2, 70),
                                                  bytes(0x01, 0x02), value(3, 1),
                                                  bytes(0x01, 0x02, 0x03, 0x04), value(4, 64),
                                                  bytes(0x01, 0x03), value(5, 63),
                                                  bytes(0xFF), value(6, 5));
        checkReverseRoundTrip(entries, false);
        checkReverseRoundTrip(entries, true);
        checkForwardLeafRoundTrip(entries, false);
        checkForwardLeafRoundTrip(entries, true);

        // Values that take pointers past one, two and three bytes.
        // Place the 20 MB payload on the smallest key (written last in reverse) so the
        // root's child pointer to 0x03 crosses the three-byte (16 MiB) distance limit.
        checkReverseRoundTrip(entries(bytes(0x01), value(7, 20_000_000),
                                      bytes(0x01, 0x02), value(8, 70_000),
                                      bytes(0x01, 0x03), value(9, 10),
                                      bytes(0x02), value(10, 70_000),
                                      bytes(0x02, 0x01), value(11, 200),
                                      bytes(0x03), value(12, 300)),
                              false);

        // Randomized reverse tries with dense and long keys.
        for (int seed = 0; seed < 15; ++seed)
        {
            Random rand = new Random(100 + seed);
            TreeMap<byte[], byte[]> randEntries = new TreeMap<>(Arrays::compareUnsigned);
            int alphabet = 1 + rand.nextInt(seed % 3 == 0 ? 256 : 6);
            int count = 1 + rand.nextInt(300);
            for (int i = 0; i < count; ++i)
            {
                byte[] key = new byte[rand.nextInt(16)];
                for (int j = 0; j < key.length; ++j)
                    key[j] = (byte) rand.nextInt(alphabet);
                randEntries.put(key, value(rand.nextInt(), 1 + rand.nextInt(120)));
            }
            checkReverseRoundTrip(randEntries, seed % 2 == 1);
            checkForwardLeafRoundTrip(randEntries, seed % 2 == 1);
        }
    }

    @Test
    public void testLeafRejectsChildKeyAndReverseRejectsAscendingKey() throws Exception
    {
        try (DataOutputBuffer out = new DataOutputBuffer();
             ForwardOnDiskTrieWriter<byte[]> writer = new ForwardOnDiskTrieWriter<>(out, SERIALIZER))
        {
            byte[] leafKey = bytes(0x10, 0x20);
            writer.addLeaf(leafKey, leafKey.length, value(1, 4));
            byte[] childKey = bytes(0x10, 0x20, 0x30);
            assertThrows(IllegalStateException.class, () -> writer.add(childKey, childKey.length, value(2, 4)));
        }

        try (DataOutputBuffer out = new DataOutputBuffer();
             ForwardOnDiskTrieWriter<byte[]> writer = new ForwardOnDiskTrieWriter<>(out, SERIALIZER, Direction.REVERSE))
        {
            byte[] high = bytes(0x10, 0x20);
            byte[] low = bytes(0x10, 0x10);
            writer.add(low, low.length, value(1, 4));
            assertThrows(IllegalArgumentException.class, () -> writer.add(high, high.length, value(2, 4)));
            assertThrows(IllegalArgumentException.class, () -> writer.add(low, low.length, value(3, 4)));
        }
    }

    @Test
    public void testPartialRootAndPathMark() throws Exception
    {
        Random rand = new Random(3);
        TreeMap<byte[], byte[]> entries = new TreeMap<>(Arrays::compareUnsigned);
        for (int i = 0; i < 200; ++i)
        {
            // Prefix-free keys.
            byte[] key = new byte[1 + rand.nextInt(6)];
            for (int j = 0; j < key.length - 1; ++j)
                key[j] = (byte) (1 + rand.nextInt(4));
            key[key.length - 1] = 0;
            entries.put(key, value(i, 1 + rand.nextInt(100)));
        }
        TreeMap<byte[], byte[]> expected = new TreeMap<>(Arrays::compareUnsigned);
        try (PooledDirectDataOutputBuffer out = new PooledDirectDataOutputBuffer(256);
             ForwardOnDiskTrieWriter<byte[]> writer = new ForwardOnDiskTrieWriter<>(out, SERIALIZER))
        {
            for (Map.Entry<byte[], byte[]> e : entries.entrySet())
            {
                // An entry only added to the partial trie.
                if (expected.size() % 37 == 0)
                {
                    TreeMap<byte[], byte[]> withNext = new TreeMap<>(expected);
                    withNext.put(e.getKey(), e.getValue());
                    checkPartial(out, writer, partial -> partial.addLeaf(e.getKey(), e.getKey().length, e.getValue()), withNext);
                }

                // Entries added after a mark and dropped with the output they wrote are not in the trie.
                int length = out.getLength();
                ForwardOnDiskTrieWriter.PathMark mark = writer.markPath();
                writer.addLeaf(e.getKey(), e.getKey().length, value(-1, 50));
                out.truncateTo(length);
                writer.restorePath(mark);

                writer.addLeaf(e.getKey(), e.getKey().length, e.getValue());
                expected.put(e.getKey(), e.getValue());
                if (expected.size() % 37 == 0)
                    checkPartial(out, writer, null, expected);
            }
            long root = writer.finish();
            checkEntries(out.copyToByteArray(), root, expected);
        }
    }

    /// The written nodes and the partial root form the trie of the entries so far.
    private static void checkPartial(PooledDirectDataOutputBuffer out,
                                     ForwardOnDiskTrieWriter<byte[]> writer,
                                     ForwardOnDiskTrieWriter.EntryAdder<byte[]> lastEntries,
                                     TreeMap<byte[], byte[]> expected) throws Exception
    {
        int written = out.getLength();
        try (OffsetOutput tail = new OffsetOutput(written))
        {
            long root = writer.finishPartial(tail, lastEntries);
            byte[] bytes = Arrays.copyOf(out.copyToByteArray(), written + tail.getLength());
            System.arraycopy(tail.toByteArray(), 0, bytes, written, tail.getLength());
            assertEquals(bytes.length, root);
            checkEntries(bytes, root, expected);
        }
    }

    private static void addPrefixed(TreeMap<byte[], byte[]> target, byte[] prefix, TreeMap<byte[], byte[]> entries)
    {
        for (Map.Entry<byte[], byte[]> e : entries.entrySet())
        {
            byte[] key = Arrays.copyOf(prefix, prefix.length + e.getKey().length);
            System.arraycopy(e.getKey(), 0, key, prefix.length, e.getKey().length);
            target.put(key, e.getValue());
        }
    }

    private static void checkEntries(byte[] trieBytes, long root, TreeMap<byte[], byte[]> entries)
    {
        OnDiskTrie<byte[]> trie = OnDiskTrie.open(ByteBuffer.wrap(trieBytes), DESERIALIZER, VERSION, false, root);
        InMemoryTrie<byte[]> expected = InMemoryTrie.shortLived(VERSION);
        try
        {
            for (Map.Entry<byte[], byte[]> e : entries.entrySet())
                expected.putSingleton(ByteComparable.preencoded(VERSION, e.getKey()), e.getValue(), (x, y) -> y);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        assertEntries(expected.entrySet(Direction.FORWARD), trie.entrySet(Direction.FORWARD), entries.size());
        assertEntries(expected.entrySet(Direction.REVERSE), trie.entrySet(Direction.REVERSE), entries.size());
    }

    /// A buffer whose positions start at `offset`.
    private static final class OffsetOutput extends DataOutputBuffer
    {
        private final long offset;

        OffsetOutput(long offset)
        {
            this.offset = offset;
        }

        @Override
        public long position()
        {
            return offset + super.position();
        }
    }

    private static void checkForwardLeafRoundTrip(TreeMap<byte[], byte[]> entries, boolean useRaw) throws Exception
    {
        List<Map.Entry<byte[], byte[]>> list = new ArrayList<>(entries.entrySet());
        byte[] trieBytes;
        long root;
        try (DataOutputBuffer out = new DataOutputBuffer();
             ForwardOnDiskTrieWriter<byte[]> writer = new ForwardOnDiskTrieWriter<>(out, SERIALIZER))
        {
            for (int i = 0; i < list.size(); i++)
            {
                byte[] key = list.get(i).getKey();
                byte[] val = list.get(i).getValue();
                boolean isLeaf = i + 1 == list.size() || !isPrefix(key, list.get(i + 1).getKey());
                if (isLeaf)
                {
                    if (useRaw && i % 2 == 0)
                    {
                        ByteBuffer raw = ByteBuffer.allocateDirect(val.length + 3);
                        raw.position(3);
                        raw.put(val);
                        writer.addRawLeaf(key, key.length, raw, 3, val.length);
                    }
                    else
                    {
                        writer.addLeaf(key, key.length, val);
                    }
                }
                else
                {
                    writer.add(key, key.length, val);
                }
            }
            root = writer.finish();
            trieBytes = out.toByteArray();
        }
        assertEquals(trieBytes.length, root);
        OnDiskTrie<byte[]> trie = OnDiskTrie.open(ByteBuffer.wrap(trieBytes), DESERIALIZER, VERSION, false, root);
        InMemoryTrie<byte[]> expected = InMemoryTrie.shortLived(VERSION);
        for (Map.Entry<byte[], byte[]> e : entries.entrySet())
            expected.putSingleton(ByteComparable.preencoded(VERSION, e.getKey()), e.getValue(), (x, y) -> y);
        assertEntries(expected.entrySet(Direction.FORWARD), trie.entrySet(Direction.FORWARD), entries.size());
        assertEntries(expected.entrySet(Direction.REVERSE), trie.entrySet(Direction.REVERSE), entries.size());
    }

    private static void checkReverseRoundTrip(TreeMap<byte[], byte[]> entries, boolean useRaw) throws Exception
    {
        List<Map.Entry<byte[], byte[]>> desc = new ArrayList<>(entries.descendingMap().entrySet());
        byte[] trieBytes;
        long root;
        try (DataOutputBuffer out = new DataOutputBuffer();
             ForwardOnDiskTrieWriter<byte[]> writer = new ForwardOnDiskTrieWriter<>(out, SERIALIZER, Direction.REVERSE))
        {
            for (int i = 0; i < desc.size(); i++)
            {
                byte[] key = desc.get(i).getKey();
                byte[] val = desc.get(i).getValue();
                boolean isLeaf = i == 0 || !isPrefix(key, desc.get(i - 1).getKey());
                if (isLeaf && useRaw && i % 2 == 0)
                {
                    ByteBuffer raw = ByteBuffer.allocateDirect(val.length + 2);
                    raw.position(2);
                    raw.put(val);
                    writer.addRawLeaf(key, key.length, raw, 2, val.length);
                }
                else if (isLeaf)
                {
                    writer.addLeaf(key, key.length, val);
                }
                else
                {
                    writer.add(key, key.length, val);
                }
            }
            root = writer.finish();
            trieBytes = out.toByteArray();
        }
        assertEquals(trieBytes.length, root);
        OnDiskTrie<byte[]> trie = OnDiskTrie.open(ByteBuffer.wrap(trieBytes), DESERIALIZER, VERSION, false, root);
        InMemoryTrie<byte[]> expected = InMemoryTrie.shortLived(VERSION);
        for (Map.Entry<byte[], byte[]> e : entries.entrySet())
            expected.putSingleton(ByteComparable.preencoded(VERSION, e.getKey()), e.getValue(), (x, y) -> y);
        assertEntries(expected.entrySet(Direction.FORWARD), trie.entrySet(Direction.FORWARD), entries.size());
        assertEntries(expected.entrySet(Direction.REVERSE), trie.entrySet(Direction.REVERSE), entries.size());

        // Written in descending order, the trie is laid out as OnDiskTrieWriter lays it out.
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            OnDiskTrieWriter.write(expected, false, SERIALIZER, out);
            assertArrayEquals(out.toByteArray(), trieBytes);
        }
    }

    private static boolean isPrefix(byte[] prefix, byte[] candidate)
    {
        if (prefix.length >= candidate.length)
            return false;
        for (int i = 0; i < prefix.length; i++)
        {
            if (prefix[i] != candidate[i])
                return false;
        }
        return true;
    }

    private static TreeMap<byte[], byte[]> entries(Object... keysAndValues)
    {
        TreeMap<byte[], byte[]> entries = new TreeMap<>(Arrays::compareUnsigned);
        for (int i = 0; i < keysAndValues.length; i += 2)
            entries.put((byte[]) keysAndValues[i], (byte[]) keysAndValues[i + 1]);
        return entries;
    }

    private static byte[] bytes(int... values)
    {
        byte[] bytes = new byte[values.length];
        for (int i = 0; i < values.length; ++i)
            bytes[i] = (byte) values[i];
        return bytes;
    }

    private static byte[] value(int seed, int length)
    {
        byte[] value = new byte[length];
        new Random(seed).nextBytes(value);
        return value;
    }
}
