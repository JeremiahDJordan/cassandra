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

import java.io.Closeable;
import java.io.IOException;

import org.apache.cassandra.io.util.RandomAccessReader;

/**
 * The entries of the pages with the keys of the rows, as {@link RowKeysWriter} writes them. For one thread.
 */
final class PagesOfRowKeys implements Closeable
{
    private static final int MAX_GUESSES = 4;

    private final RandomAccessReader input;
    private final long start;
    private final int pages;

    /** Of the entry that was read last. */
    int firstRow;
    /** In the file with the keys. */
    int place;
    long firstToken;

    PagesOfRowKeys(RandomAccessReader input, long start, int pages)
    {
        this.input = input;
        this.start = start;
        this.pages = pages;
    }

    void read(int page) throws IOException
    {
        input.seek(entry(page));
        firstRow = input.readInt();
        place = input.readInt();
        firstToken = input.readLong();
    }

    private long entry(long page)
    {
        return start + page * RowKeysWriter.DIRECTORY_ENTRY_BYTES;
    }

    /**
     * The pages have about as many rows, and the tokens are spread evenly. So the place of the entry is guessed first, as each one that is read far from the last one can be
     * a read of the disk.
     *
     * @param isToken whether the bound is a token, or else a row
     * @param first about what the first page starts with
     * @param end about what a page after the last one would start with
     * @return the last page that starts before the bound, or the first page
     */
    int lastBefore(long bound, boolean isToken, double first, double end) throws IOException
    {
        int low = 0;
        int high = pages - 1;
        for (int guesses = 0; low < high; guesses++)
        {
            boolean isGuess = guesses < MAX_GUESSES && first < end;
            int page = (low + high + 1) >>> 1;
            if (isGuess)
                page = low + (int) Math.max(1, Math.min(high - low, (bound - first) / (end - first) * (high + 1 - low)));
            long startOfPage = startOf(page, isToken);
            if (startOfPage >= bound)
            {
                high = page - 1;
                end = startOfPage;
                continue;
            }
            low = page;
            first = startOfPage;
            if (!isGuess || low == high)
                continue;
            // the next entry tells whether the guess is right
            startOfPage = startOf(low + 1, isToken);
            if (startOfPage >= bound)
                return low;
            low++;
            first = startOfPage;
        }
        return low;
    }

    private long startOf(int page, boolean isToken) throws IOException
    {
        read(page);
        return isToken ? firstToken : firstRow;
    }

    @Override
    public void close()
    {
        input.close();
    }
}
