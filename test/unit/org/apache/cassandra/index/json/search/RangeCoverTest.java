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

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class RangeCoverTest
{
    /** The replicas of each range that are wanted, or all if it has fewer. */
    private static List<RangeCover.Range<Integer>> wanted(List<List<Integer>> ranges, int wanted)
    {
        return ranges.stream().map(replicas -> new RangeCover.Range<>(replicas, Math.min(wanted, replicas.size()))).collect(Collectors.toList());
    }

    private static Set<Integer> cover(List<List<Integer>> ranges, Integer... chosen)
    {
        return cover(1, ranges, chosen);
    }

    private static Set<Integer> cover(int wanted, List<List<Integer>> ranges, Integer... chosen)
    {
        Set<Integer> nodes = new LinkedHashSet<>(List.of(chosen));
        RangeCover.complete(wanted(ranges, wanted), nodes, replicas -> (a, b) -> 0);
        return nodes;
    }

    /** One token for each node; the node of the range and the next ones have it. */
    private static List<List<Integer>> ring(int nodes, int copies)
    {
        List<List<Integer>> ranges = new ArrayList<>();
        for (int range = 0; range < nodes; range++)
        {
            List<Integer> replicas = new ArrayList<>();
            for (int i = 0; i < copies; i++)
                replicas.add((range + i) % nodes);
            ranges.add(replicas);
        }
        return ranges;
    }

    @Test
    public void testOneTokenForEachNode()
    {
        assertThat(cover(ring(3, 3))).containsExactly(0);
        assertThat(cover(ring(1, 1))).containsExactly(0);
        assertThat(cover(ring(4, 1))).containsExactly(0, 1, 2, 3);
        assertThat(cover(ring(9, 3))).hasSize(3);
        assertThat(cover(ring(300, 3))).hasSizeLessThanOrEqualTo(101);
    }

    @Test
    public void testNodesThatAreChosenAlready()
    {
        assertThat(cover(ring(3, 3), 2)).containsExactly(2);
        assertThat(cover(ring(9, 3), 4)).startsWith(4).hasSizeLessThanOrEqualTo(4);
        // a node that has no range any more
        assertThat(cover(ring(3, 3), 7)).containsExactly(7, 0);
    }

    private static Map<Integer, Set<Integer>> groups(List<List<Integer>> ranges, int groups)
    {
        return RangeCover.wholeGroups(wanted(ranges, 1), node -> node % groups);
    }

    @Test
    public void testWholeRacks()
    {
        // each range has one replica in each of three racks
        assertThat(groups(ring(9, 3), 3)).isEqualTo(Map.of(0, Set.of(0, 3, 6), 1, Set.of(1, 4, 7), 2, Set.of(2, 5, 8)));
        // the first rack has lost a node
        List<List<Integer>> ranges = ring(9, 3);
        ranges.forEach(replicas -> replicas.remove((Integer) 3));
        assertThat(groups(ranges, 3)).isEqualTo(Map.of(1, Set.of(1, 4, 7), 2, Set.of(2, 5, 8)));
        // more replicas than racks, and more racks than replicas
        assertThat(groups(ring(9, 3), 1)).isEmpty();
        assertThat(groups(ring(8, 3), 4)).isEmpty();
    }

    @Test
    public void testSeveralReplicas()
    {
        assertThat(cover(2, ring(3, 3))).containsExactly(0, 1);
        assertThat(cover(3, ring(3, 3))).containsExactly(0, 1, 2);
        assertThat(cover(2, ring(4, 2))).containsExactlyInAnyOrder(0, 1, 2, 3);
        // a node that is chosen counts once for each of its ranges, and is not chosen again
        assertThat(cover(2, ring(3, 3), 2)).containsExactly(2, 0);
        assertThat(cover(2, ring(3, 3), 2, 1)).containsExactly(2, 1);
        assertThat(cover(2, ring(9, 3))).hasSizeBetween(6, 7);
    }

    @Test
    public void testRandomRanges()
    {
        for (long seed = 0; seed < 200; seed++)
        {
            Random random = new Random(seed);
            int nodes = 3 + random.nextInt(30);
            List<List<Integer>> ranges = new ArrayList<>();
            for (int i = nodes * (1 + random.nextInt(16)); i > 0; i--)
            {
                List<Integer> all = new ArrayList<>();
                for (int node = 0; node < nodes; node++)
                    all.add(node);
                Collections.shuffle(all, random);
                ranges.add(all.subList(0, 1 + random.nextInt(3)));
            }
            for (int wanted = 1; wanted <= 3; wanted++)
            {
                Set<Integer> cover = cover(wanted, ranges);
                assertCovered(seed, ranges, cover, wanted);
                assertThat(cover(wanted, ranges)).containsExactlyElementsOf(cover);

                // one of them fails, and the others have answered
                Integer failed = new ArrayList<>(cover).get(random.nextInt(cover.size()));
                List<List<Integer>> left = ranges.stream().map(replicas -> replicas.stream().filter(node -> !node.equals(failed)).collect(Collectors.toList()))
                                                 .filter(replicas -> !replicas.isEmpty()).collect(Collectors.toList());
                cover.remove(failed);
                Set<Integer> completed = cover(wanted, left, cover.toArray(new Integer[0]));
                assertThat(completed).containsAll(cover).doesNotContain(failed);
                assertCovered(seed, left, completed, wanted);
            }
        }
    }

    private static void assertCovered(long seed, List<List<Integer>> ranges, Set<Integer> cover, int wanted)
    {
        for (List<Integer> replicas : ranges)
            assertThat(replicas.stream().filter(cover::contains).count()).as("seed %s", seed).isGreaterThanOrEqualTo(Math.min(wanted, replicas.size()));
    }
}
