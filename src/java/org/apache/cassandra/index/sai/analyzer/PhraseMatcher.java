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

package org.apache.cassandra.index.sai.analyzer;

import org.agrona.collections.IntArrayList;

/**
 * The tokens of a phrase, which match by their positions in a text. The slop is that of Lucene's {@code PhraseQuery}, which is how many positions the shifts of the tokens
 * from their offsets in the phrase can differ by. Repeated tokens share one array of positions but have separate offsets.
 */
public final class PhraseMatcher
{
    /** Position gap separating adjacent values in multi-value fields. */
    public static final int MULTI_VALUE_POSITION_GAP = 256;

    private final int slop;
    private final IntArrayList termIds = new IntArrayList();
    private final IntArrayList offsets = new IntArrayList();
    // the preceding token of the same term, or -1
    private final IntArrayList repeated = new IntArrayList();
    // the last token of each term
    private final IntArrayList lastTokens = new IntArrayList();

    public PhraseMatcher(int slop)
    {
        this.slop = slop;
    }

    public int size()
    {
        return termIds.size();
    }

    public int slop()
    {
        return slop;
    }

    public int phraseSpan()
    {
        return offsets.isEmpty() ? 0 : offsets.getInt(offsets.size() - 1);
    }

    /**
     * Returns whether {@code phraseSpan + slop >= MULTI_VALUE_POSITION_GAP}, in which case positions
     * alone cannot rule out cross-element matches and the caller must verify against the source text.
     */
    public boolean exceedsMultiValueGap()
    {
        return (long) phraseSpan() + slop >= MULTI_VALUE_POSITION_GAP;
    }

    /**
     * A token that repeats a term at the same offset is left out, as one occurrence satisfies both.
     *
     * @param termId the numbers of the terms begin with 0, in the order in which they are added first
     * @param offset not before that of the token before it, and 0 for the first one
     */
    public void add(int termId, int offset)
    {
        if (termId == lastTokens.size())
            lastTokens.addInt(-1);
        int previous = lastTokens.getInt(termId);
        if (previous >= 0 && offsets.getInt(previous) == offset)
            return;
        lastTokens.setInt(termId, termIds.size());
        termIds.addInt(termId);
        offsets.addInt(offset);
        repeated.addInt(previous);
    }

    /**
     * Whether each token has an occurrence, and a repeated token one of its own, so that the differences between the
     * position of the occurrence and the offset of the token in the phrase are within the slop of each other.
     *
     * @param positions of each term, ascending, at least one
     */
    public boolean matches(int[][] positions)
    {
        int[] counts = new int[positions.length];
        for (int i = 0; i < positions.length; i++)
            counts[i] = positions[i].length;
        return matches(positions, counts);
    }

    /**
     * Reusable-buffer overload of {@link #matches(int[][])} reading only {@code positions[t][0..counts[t])}.
     */
    public boolean matches(int[][] positions, int[] counts)
    {
        return frequency(positions, counts, true) > 0;
    }

    /** Each match counts less the further the shifts are apart. */
    public float frequency(int[][] positions, int[] counts, boolean firstOnly)
    {
        if (termIds.isEmpty())
            return 0;
        if (!firstOnly && slop > 0 && termIds.size() > 1)
            return sloppyFrequency(positions, counts);

        // Each token takes its earliest occurrence from the start on. If that is too far from the start, all starts
        // fail until it's within the slop, so the start and the cursors only move forward. Earlier tokens only need
        // rechecking when one of them falls behind the new start. Without slop this looks for a start that all tokens
        // line up with. Occurrences of one term can be taken in the order of its tokens, as swapping two of them
        // doesn't narrow the range of the shifts.
        int[] cursors = new int[termIds.size()];
        long start = -offsets.getInt(offsets.size() - 1);
        long minShift = Long.MAX_VALUE;
        int matches = 0;
        int i = 0;
        while (true)
        {
            int termId = termIds.getInt(i);
            int count = counts[termId];
            if (cursors[i] >= count)
                return matches;
            int[] occurrences = positions[termId];
            int offset = offsets.getInt(i);
            long minimum = start + offset;
            int previous = repeated.getInt(i);
            if (previous >= 0)
                minimum = Math.max(minimum, occurrences[cursors[previous]] + 1L);
            while (occurrences[cursors[i]] < minimum)
            {
                cursors[i]++;
                if (cursors[i] == count)
                    return matches;
            }
            long shift = (long) occurrences[cursors[i]] - offset;
            long earliestStart = shift - slop;
            if (earliestStart > start)
            {
                start = earliestStart;
                if (minShift < earliestStart)
                {
                    minShift = Long.MAX_VALUE;
                    i = 0;
                    continue;
                }
            }
            minShift = Math.min(minShift, shift);
            if (++i < cursors.length)
                continue;
            if (firstOnly)
                return 1;
            matches++;
            start = minShift + 1;
            minShift = Long.MAX_VALUE;
            i = 0;
        }
    }

    /** As in Lucene's SloppyPhraseMatcher, advance the least shifted token past the next one, counting the shortest match on the way. */
    private float sloppyFrequency(int[][] positions, int[] counts)
    {
        int[] cursors = new int[termIds.size()];
        long[] shifts = new long[cursors.length];
        int lead = -1;
        long next = Long.MAX_VALUE;
        long distance = Long.MAX_VALUE;
        float sum = 0;
        while (true)
        {
            long end = Long.MIN_VALUE;
            for (int i = 0; i < cursors.length; i++)
            {
                int term = termIds.getInt(i);
                int previous = repeated.getInt(i);
                // Each repetition needs a later occurrence, even when several terms share a position.
                if (previous >= 0)
                {
                    int[] places = positions[term];
                    while (cursors[i] < counts[term] && places[cursors[i]] <= places[cursors[previous]])
                        cursors[i]++;
                }
                if (cursors[i] == counts[term])
                    return distance <= slop ? sum + 1f / (1 + distance) : sum;
                shifts[i] = (long) positions[term][cursors[i]] - offsets.getInt(i);
                end = Math.max(end, shifts[i]);
            }
            if (lead < 0 || shifts[lead] > next)
            {
                if (distance <= slop)
                    sum += 1f / (1 + distance);
                lead = 0;
                next = Long.MAX_VALUE;
                for (int i = 1; i < shifts.length; i++)
                {
                    if (shifts[i] < shifts[lead])
                    {
                        next = shifts[lead];
                        lead = i;
                    }
                    else
                        next = Math.min(next, shifts[i]);
                }
                distance = end - shifts[lead];
            }
            else
                distance = Math.min(distance, end - shifts[lead]);
            cursors[lead]++;
        }
    }
}
