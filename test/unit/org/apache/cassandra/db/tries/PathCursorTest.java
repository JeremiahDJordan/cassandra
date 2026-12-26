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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.junit.Assert.assertEquals;

public class PathCursorTest
{
    static
    {
        CassandraRelevantProperties.TRIE_DEBUG.setBoolean(true);
    }

    @Test
    public void testMatchesTrieInMemory() throws TrieSpaceExhaustedException
    {
        for (int[] lengths : new int[][]{ { 6 }, { 2, 6 }, { 2, 4, 6 }, { 0, 3, 6 }, { 5, 6 } })
        {
            byte[] key = { 1, 2, 3, (byte) 0x80, (byte) 0xFF, 6 };
            String[] contents = new String[lengths.length];
            InMemoryDeletionAwareTrie<String, TestRangeState> expected = InMemoryDeletionAwareTrie.shortLived(VERSION);
            for (int i = 0; i < lengths.length; i++)
            {
                contents[i] = "content" + i;
                expected.putSingleton(ByteComparable.preencoded(VERSION, Arrays.copyOf(key, lengths[i])), contents[i], (e, u) -> u);
            }

            DeletionAwareTrie<String, TestRangeState> path = DeletionAwareTrie.path(key, VERSION, lengths, contents);
            assertSameContent(expected, path);
            for (int length = 1; length <= key.length; length++)
            {
                ByteComparable prefix = ByteComparable.preencoded(VERSION, Arrays.copyOf(key, length));
                assertSameContent(expected.tailTrie(prefix, false), path.tailTrie(prefix, false));
            }

            InMemoryDeletionAwareTrie<String, TestRangeState> copy = InMemoryDeletionAwareTrie.shortLived(VERSION);
            copy.apply(path, (e, u) -> u, (e, u) -> u, (v, d) -> v, (d, v) -> v, true, x -> false);
            assertSameContent(expected, copy);
        }
    }

    private static void assertSameContent(DeletionAwareTrie<String, TestRangeState> expected, DeletionAwareTrie<String, TestRangeState> actual)
    {
        for (Direction direction : Direction.values())
            assertEquals(entries(expected, direction), entries(actual, direction));
    }

    private static List<String> entries(DeletionAwareTrie<String, TestRangeState> trie, Direction direction)
    {
        List<String> entries = new ArrayList<>();
        for (Map.Entry<ByteComparable.Preencoded, String> entry : trie.entrySet(direction))
            entries.add(entry.getKey().byteComparableAsString(VERSION) + "=" + entry.getValue());
        return entries;
    }
}
