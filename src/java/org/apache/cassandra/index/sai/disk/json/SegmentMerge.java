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

package org.apache.cassandra.index.sai.disk.json;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import com.google.common.base.Preconditions;

/**
 * Writes the segments of the sstables that a compaction or a flush makes, from the segments of its inputs. The rows of all outputs are
 * numbered one after the other; a map says for each row of an input which of them has its document. All outputs are
 * written in one pass over the inputs.
 */
public final class SegmentMerge
{
    /** In a map: the document of the row is in no output. */
    public static final int DROPPED = -1;

    private final KeySource[] inputs;
    private final RowNumbers[] maps;
    private final SegmentWriter[] outputs;
    /** The first row of each output, and the end of the last. */
    private final int[] bounds;

    /**
     * A tree of losers. An input that lost a match stays at the node, and the winner goes on; at the top is the input with the smallest key.
     */
    private final int[] losers;
    private int winner;
    /**
     * For each input how many bytes its key shares with that of the input which beat it, or, for the winner of the last round, with the
     * key taken then; -1 at the end of the input.
     */
    private final int[] shared;
    /** For each output, how many bytes the last key taken shares with the last one that was written. */
    private final int[] sharedWithWritten;

    /** The key taken last. */
    private byte[] key = new byte[2048];
    private int length;

    private int[] rows = new int[4096];
    private int[] merged = new int[4096];
    private final int[] runs;

    /**
     * @param maps for each input the row of the outputs of each of its rows, or {@link #DROPPED}
     * @param bounds the first row of each output, and the end
     */
    public SegmentMerge(List<? extends KeySource> inputs, List<int[]> maps, List<SegmentWriter> outputs, int[] bounds)
    {
        this(inputs, numbers(maps), outputs, bounds);
    }

    private static RowNumbers[] numbers(List<int[]> maps)
    {
        RowNumbers[] numbers = new RowNumbers[maps.size()];
        for (int i = 0; i < numbers.length; i++)
            numbers[i] = new RowNumbers(maps.get(i));
        return numbers;
    }

    /**
     * @param maps for each input the rows of the outputs
     * @param bounds the first row of each output, and the end
     */
    public SegmentMerge(List<? extends KeySource> inputs, RowNumbers[] maps, List<SegmentWriter> outputs, int[] bounds)
    {
        Preconditions.checkArgument(inputs.size() == maps.length && bounds.length == outputs.size() + 1);
        this.inputs = inputs.toArray(new KeySource[0]);
        this.maps = maps;
        this.outputs = outputs.toArray(new SegmentWriter[0]);
        this.bounds = bounds;
        this.shared = new int[inputs.size()];
        this.losers = new int[Math.max(1, inputs.size())];
        this.sharedWithWritten = new int[outputs.size()];
        this.runs = new int[inputs.size() + 1];
    }

    public void write() throws IOException
    {
        for (int i = 0; i < inputs.length; i++)
            shared[i] = inputs[i].advance() ? 0 : -1;
        winner = inputs.length == 0 ? -1 : build(1);

        while (winner >= 0 && shared[winner] >= 0)
        {
            KeySource first = inputs[winner];
            for (int output = 0; output < outputs.length; output++)
                sharedWithWritten[output] = Math.min(sharedWithWritten[output], shared[winner]);
            takeKey(first);
            boolean isDerived = first.isDerived();

            int count = 0;
            int runCount = 0;
            boolean isSame;
            do
            {
                if (!isDerived)
                {
                    int start = count;
                    count = addRows(winner, start);
                    if (count > start)
                        runs[runCount++] = start;
                }
                shared[winner] = inputs[winner].advance() ? inputs[winner].shared() : -1;
                replay();
                isSame = shared[winner] == length && inputs[winner].length() == length;
            }
            while (isSame);

            if (runCount > 1)
                mergeRuns(runCount, count);
            writeRows(count);
        }
        for (KeySource input : inputs)
            input.finish();
        for (SegmentWriter output : outputs)
            output.finish();
    }

    private void takeKey(KeySource input)
    {
        length = input.length();
        if (key.length < length)
            key = Arrays.copyOf(key, length * 2);
        // the last key taken shares these bytes
        int from = Math.min(shared[winner], length);
        System.arraycopy(input.key(), from, key, from, length - from);
    }

    /**
     * Plays the first matches below a node.
     *
     * @return the winner
     */
    private int build(int node)
    {
        if (node >= inputs.length)
            return node - inputs.length;
        int left = build(2 * node);
        int right = build(2 * node + 1);
        return play(node, left, right);
    }

    /**
     * Plays the matches of the last winner with its new key.
     */
    private void replay()
    {
        int input = winner;
        for (int node = (input + inputs.length) / 2; node > 0; node /= 2)
            input = play(node, input, losers[node]);
        winner = input;
    }

    /**
     * Of two keys that are greater than the last one taken, the one that shares more bytes with it is the smaller one, and what the other shares with
     * the smaller one is what it shares with the last. Only keys that share the same number are compared, from there on.
     */
    private int play(int node, int a, int b)
    {
        int loser;
        if (shared[a] != shared[b])
            loser = shared[a] < shared[b] ? a : b;
        else if (shared[a] < 0)
            loser = b;
        else
        {
            KeySource left = inputs[a];
            KeySource right = inputs[b];
            int from = shared[a];
            int mismatch = Arrays.mismatch(left.key(), from, left.length(), right.key(), from, right.length());
            int same = mismatch < 0 ? left.length() : from + mismatch;
            boolean isLess = mismatch < 0 || same == left.length()
                             || same < right.length() && (left.key()[same] & 0xFF) < (right.key()[same] & 0xFF);
            loser = isLess ? b : a;
            shared[loser] = same;
        }
        losers[node] = loser;
        return loser == a ? b : a;
    }

    /**
     * Adds the rows of the outputs that have the current key of an input.
     *
     * @return the number of rows now
     */
    private int addRows(int index, int start) throws IOException
    {
        KeySource input = inputs[index];
        RowNumbers map = maps[index];
        int added = input.count();
        if (start + added > rows.length)
            rows = Arrays.copyOf(rows, Math.max(start + added, rows.length * 2));
        input.rows(rows, start);
        int count = start;
        boolean isOrdered = true;
        for (int from = start; from < start + added; from++)
        {
            int row = map.get(rows[from]);
            if (row == DROPPED)
                continue;
            isOrdered &= count == start || rows[count - 1] < row;
            rows[count++] = row;
        }
        // the rows of a segment in memory are in the order in which they came
        if (!isOrdered)
            Arrays.sort(rows, start, count);
        return count;
    }

    private void mergeRuns(int runCount, int count)
    {
        if (merged.length < count)
            merged = new int[rows.length];
        while (runCount > 1)
        {
            runs[runCount] = count;
            int left = 0;
            for (int i = 0; i < runCount; i += 2)
            {
                int start = runs[i];
                int middle = runs[Math.min(i + 1, runCount)];
                int end = runs[Math.min(i + 2, runCount)];
                mergeTwo(start, middle, end);
                runs[left++] = start;
            }
            runCount = left;
            int[] swap = rows;
            rows = merged;
            merged = swap;
        }
        if (merged.length < rows.length)
            merged = new int[rows.length];
    }

    private void mergeTwo(int start, int middle, int end)
    {
        int a = start;
        int b = middle;
        int to = start;
        while (a < middle && b < end)
            merged[to++] = rows[a] < rows[b] ? rows[a++] : rows[b++];
        System.arraycopy(rows, a, merged, to, middle - a);
        System.arraycopy(rows, b, merged, to + middle - a, end - b);
    }

    private void writeRows(int count) throws IOException
    {
        int from = 0;
        for (int output = 0; output < outputs.length && from < count; output++)
        {
            int end = bounds[output + 1];
            int to = from;
            if (rows[count - 1] < end)
                to = count;
            else if (rows[from] < end)
            {
                to = Arrays.binarySearch(rows, from, count, end);
                to = to < 0 ? -to - 1 : to;
            }
            if (to == from)
                continue;
            int first = bounds[output];
            for (int i = from; first > 0 && i < to; i++)
                rows[i] -= first;
            outputs[output].add(key, length, sharedWithWritten[output], rows, from, to - from);
            sharedWithWritten[output] = Integer.MAX_VALUE;
            from = to;
        }
    }
}
