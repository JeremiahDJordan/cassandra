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
import java.util.BitSet;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.index.sai.disk.PostingList;

import static org.assertj.core.api.Assertions.assertThat;

public class RowRunsTest
{
    @Test
    public void testFilter()
    {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        for (int i = 0; i < 2000; i++)
        {
            int rowCount = 1 + random.nextInt(random.nextBoolean() ? 20 : 5000);
            int oneIn = 1 + random.nextInt(random.nextBoolean() ? 3 : 200);
            BitSet inRuns = new BitSet();
            boolean isIn = random.nextBoolean();
            for (int row = 0; row < rowCount; row++)
            {
                isIn ^= random.nextInt(oneIn) == 0;
                inRuns.set(row, isIn);
            }
            int[] bounds = new int[2 * rowCount + 2];
            int size = 0;
            for (int row = inRuns.nextSetBit(0); row >= 0; row = inRuns.nextSetBit(bounds[size - 1]))
            {
                bounds[size++] = row;
                bounds[size++] = inRuns.nextClearBit(row);
            }
            RowRuns runs = RowRuns.of(Arrays.copyOf(bounds, size), rowCount);
            if (runs == null)
                continue;
            for (int batch : new int[]{ 0, 1, 2, 1 + random.nextInt(rowCount) })
            {
                int[] rows = random.ints(batch, 0, rowCount).sorted().distinct().toArray();
                int[] expected = Arrays.stream(rows).filter(inRuns::get).toArray();
                int kept = runs.filter(rows, rows.length);
                assertThat(Arrays.copyOf(rows, kept)).as("seed %d", seed).isEqualTo(expected);
            }
        }
    }

    private static BitSet rowsOf(PostingList list) throws IOException
    {
        BitSet rows = new BitSet();
        for (int row = list.nextPosting(); row != PostingList.END_OF_STREAM; row = list.nextPosting())
            rows.set(row);
        return rows;
    }
}
