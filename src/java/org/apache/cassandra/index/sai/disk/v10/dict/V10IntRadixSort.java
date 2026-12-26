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

package org.apache.cassandra.index.sai.disk.v10.dict;

import java.util.Arrays;

/**
 * In-place 8-bit LSD radix sort and deduplication for non-negative segment row IDs.
 * Skips constant high bytes so typical segments (&lt; 16M rows) finish in 2-3 linear passes.
 */
public final class V10IntRadixSort
{
    private static final int RADIX_THRESHOLD = 64;

    private V10IntRadixSort()
    {
    }

    /**
     * Sorts {@code data[0..count)} ascending and removes duplicates in place, returning the unique count.
     */
    public static int sortAndDeduplicate(int[] data, int count)
    {
        if (count <= 1)
            return count;

        if (count <= RADIX_THRESHOLD)
        {
            Arrays.sort(data, 0, count);
            return deduplicateSorted(data, count);
        }

        int maxVal = 0;
        boolean alreadySorted = true;
        int prev = data[0];
        if (prev > maxVal)
            maxVal = prev;
        for (int i = 1; i < count; i++)
        {
            int v = data[i];
            if (v > maxVal)
                maxVal = v;
            if (v < prev)
                alreadySorted = false;
            prev = v;
        }
        if (alreadySorted)
            return deduplicateSorted(data, count);

        int passes = maxVal <= 0xFF ? 1 : maxVal <= 0xFFFF ? 2 : maxVal <= 0xFFFFFF ? 3 : 4;
        int[] src = data;
        int[] dst = new int[count];
        int[] counts = new int[256];

        for (int pass = 0; pass < passes; pass++)
        {
            int shift = pass << 3;
            Arrays.fill(counts, 0);
            for (int i = 0; i < count; i++)
                counts[(src[i] >>> shift) & 0xFF]++;

            // Skip pass if all values fall in a single bucket.
            boolean singleBucket = false;
            for (int b = 0; b < 256; b++)
            {
                if (counts[b] == count)
                {
                    singleBucket = true;
                    break;
                }
            }
            if (singleBucket)
                continue;

            int sum = 0;
            for (int b = 0; b < 256; b++)
            {
                int c = counts[b];
                counts[b] = sum;
                sum += c;
            }
            for (int i = 0; i < count; i++)
            {
                int v = src[i];
                int bucket = (v >>> shift) & 0xFF;
                dst[counts[bucket]++] = v;
            }

            int[] tmp = src;
            src = dst;
            dst = tmp;
        }

        if (src != data)
            System.arraycopy(src, 0, data, 0, count);

        return deduplicateSorted(data, count);
    }

    private static int deduplicateSorted(int[] data, int count)
    {
        int out = 1;
        int prev = data[0];
        for (int i = 1; i < count; i++)
        {
            int v = data[i];
            if (v != prev)
            {
                data[out++] = v;
                prev = v;
            }
        }
        return out;
    }
}
