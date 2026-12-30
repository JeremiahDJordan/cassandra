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

package org.apache.cassandra.service.reads.trie;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;

import org.junit.Test;

import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryTrie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.junit.Assert.assertEquals;

public class BranchCursorTest
{
    private static final ByteComparable.Version VERSION = ByteComparable.Version.OSS50;

    private final Random random = new Random(20261223);

    /// Walks give what the trie has in the branches, from wherever they skip to.
    @Test
    public void testWalksWithSkips() throws Exception
    {
        for (int round = 0; round < 20000; round++)
        {
            TreeSet<byte[]> content = randomPaths(random.nextInt(30));
            byte[][] branches = randomBranches();
            List<byte[]> expected = new ArrayList<>();
            for (byte[] path : content)
            {
                if (branchOf(path, branches) >= 0)
                    expected.add(path);
            }

            try (BranchCursor<byte[]> cursor = new BranchCursor<>(trie(content).cursor(Direction.FORWARD), branches))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                byte[] found = cursor.advanceToContent(path);
                int next = 0;
                while (next < expected.size())
                {
                    assertPath(expected.get(next), found, path);
                    if (random.nextInt(3) > 0)
                    {
                        next++;
                        found = cursor.advanceToContent(path);
                        continue;
                    }

                    byte[] current = expected.get(next);
                    int depth = 1 + random.nextInt(current.length + 1);
                    byte[] target = Arrays.copyOf(current, depth);
                    target[depth - 1] = (byte) (depth > current.length ? random.nextInt(5) : current[depth - 1] + 1 + random.nextInt(2));
                    while (next < expected.size() && Arrays.compareUnsigned(expected.get(next), target) < 0)
                        next++;
                    long position = cursor.skipTo(Cursor.encode(depth, target[depth - 1] & 0xFF, Direction.FORWARD));
                    if (Cursor.isExhausted(position))
                    {
                        found = null;
                        continue;
                    }
                    path.resetPathLength(Cursor.depth(position) - 1);
                    path.addPathByte(Cursor.incomingTransition(position));
                    found = BasicCursor.content(cursor, position);
                    if (found == null)
                        found = cursor.advanceToContent(path);
                }
                assertEquals(null, found);
            }
        }
    }

    @Test
    public void testNextBranch() throws Exception
    {
        for (int round = 0; round < 20000; round++)
        {
            TreeSet<byte[]> content = randomPaths(random.nextInt(30));
            byte[][] branches = randomBranches();
            TreeSet<Integer> expected = new TreeSet<>();
            for (byte[] path : content)
                expected.add(branchOf(path, branches));
            expected.remove(-1);

            List<Integer> found = new ArrayList<>();
            try (BranchCursor<byte[]> cursor = new BranchCursor<>(trie(content).cursor(Direction.FORWARD), branches))
            {
                for (int branch = cursor.nextBranch(); branch >= 0; branch = cursor.nextBranch())
                {
                    found.add(branch);
                    assertEquals(branches[branch].length, Cursor.depth(cursor.encodedPosition()));
                    // Read some of the branch, or all of it, which leads to the next one.
                    for (int steps = random.nextInt(10); steps > 0; steps--)
                    {
                        if (Cursor.depth(cursor.advance()) <= branches[branch].length)
                            break;
                    }
                }
            }
            assertEquals(new ArrayList<>(expected), found);
        }
    }

    private static void assertPath(byte[] expected, byte[] found, TriePathReconstructor path)
    {
        assertEquals(Arrays.toString(expected), Arrays.toString(found));
        assertEquals(Arrays.toString(expected), Arrays.toString(Arrays.copyOf(path.keyBytes, path.keyPos)));
    }

    private static int branchOf(byte[] path, byte[][] branches)
    {
        for (int i = 0; i < branches.length; i++)
        {
            if (path.length >= branches[i].length && Arrays.equals(path, 0, branches[i].length, branches[i], 0, branches[i].length))
                return i;
        }
        return -1;
    }

    private static InMemoryTrie<byte[]> trie(Iterable<byte[]> paths) throws TrieSpaceExhaustedException
    {
        InMemoryTrie<byte[]> trie = InMemoryTrie.shortLived(VERSION);
        for (byte[] path : paths)
            trie.putSingleton(ByteComparable.preencoded(VERSION, path), path, (existing, update) -> update);
        return trie;
    }

    private TreeSet<byte[]> randomPaths(int count)
    {
        TreeSet<byte[]> paths = new TreeSet<>(Arrays::compareUnsigned);
        for (int i = 0; i < count; i++)
        {
            byte[] path = new byte[1 + random.nextInt(6)];
            for (int j = 0; j < path.length; j++)
                path[j] = (byte) random.nextInt(4);
            paths.add(path);
        }
        return paths;
    }

    /// Ascending paths of which none is a prefix of another
    private byte[][] randomBranches()
    {
        List<byte[]> branches = new ArrayList<>();
        for (byte[] path : randomPaths(1 + random.nextInt(8)))
        {
            if (branchOf(path, branches.toArray(new byte[0][])) < 0)
                branches.add(path);
        }
        return branches.toArray(new byte[0][]);
    }
}
