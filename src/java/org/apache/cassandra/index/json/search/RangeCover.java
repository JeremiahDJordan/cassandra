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
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Function;

/**
 * Chooses a few nodes that together have all the token ranges, each as often as it is wanted.
 */
final class RangeCover
{
    /**
     * The replicas of a token range, of which some are asked.
     */
    static final class Range<T>
    {
        private final List<T> replicas;
        private final int wanted;

        /**
         * @param wanted at least one, and at most the number of the replicas
         */
        Range(List<T> replicas, int wanted)
        {
            this.replicas = replicas;
            this.wanted = wanted;
        }
    }

    private RangeCover()
    {
    }

    /**
     * @return the nodes of each group that has one replica of every range, so that each row is on one of them, by the group in its natural order
     */
    static <T, G extends Comparable<G>> SortedMap<G, Set<T>> wholeGroups(List<Range<T>> ranges, Function<T, G> groupOf)
    {
        SortedMap<G, Set<T>> nodesByGroup = new TreeMap<>();
        Map<G, Integer> rangesByGroup = new HashMap<>();
        Set<G> withSeveral = new HashSet<>();
        for (Range<T> range : ranges)
        {
            Set<G> groups = new HashSet<>();
            for (T node : range.replicas)
            {
                G group = groupOf.apply(node);
                nodesByGroup.computeIfAbsent(group, key -> new LinkedHashSet<>()).add(node);
                if (groups.add(group))
                    rangesByGroup.merge(group, 1, Integer::sum);
                else
                    withSeveral.add(group);
            }
        }
        nodesByGroup.keySet().removeIf(group -> withSeveral.contains(group) || rangesByGroup.get(group) < ranges.size());
        return nodesByGroup;
    }

    /**
     * Adds nodes for each range of which fewer replicas than wanted are chosen: the preferred replica with the most such ranges, the first of them if
     * several have as many. Equal ranges and replicas always give the same nodes.
     *
     * @param chosen the nodes to begin with, to which the others are added
     */
    static <T> void complete(List<Range<T>> ranges, Set<T> chosen, Function<List<T>, Comparator<T>> order)
    {
        Map<T, List<Integer>> rangesByNode = new HashMap<>();
        int[] missing = new int[ranges.size()];
        for (int i = 0; i < missing.length; i++)
        {
            missing[i] = ranges.get(i).wanted;
            for (T node : ranges.get(i).replicas)
                rangesByNode.computeIfAbsent(node, key -> new ArrayList<>()).add(i);
        }

        // how many of the ranges of a node are still open
        Map<T, Integer> open = new HashMap<>();
        rangesByNode.forEach((node, positions) -> open.put(node, positions.size()));
        for (T node : chosen)
            cover(node, ranges, rangesByNode, open, missing);

        for (int i = 0; i < missing.length; i++)
        {
            if (missing[i] == 0)
                continue;
            Comparator<T> preferred = order.apply(ranges.get(i).replicas);
            while (missing[i] > 0)
            {
                T best = null;
                for (T node : ranges.get(i).replicas)
                {
                    if (chosen.contains(node))
                        continue;
                    int comparison = best == null ? -1 : preferred.compare(node, best);
                    if (comparison < 0 || comparison == 0 && open.get(node) > open.get(best))
                        best = node;
                }
                chosen.add(best);
                cover(best, ranges, rangesByNode, open, missing);
            }
        }
    }

    private static <T> void cover(T node, List<Range<T>> ranges, Map<T, List<Integer>> rangesByNode, Map<T, Integer> open, int[] missing)
    {
        List<Integer> positions = rangesByNode.get(node);
        if (positions == null)
            return;
        for (int position : positions)
        {
            if (missing[position] == 0 || --missing[position] > 0)
                continue;
            for (T replica : ranges.get(position).replicas)
                open.merge(replica, -1, Integer::sum);
        }
    }
}
