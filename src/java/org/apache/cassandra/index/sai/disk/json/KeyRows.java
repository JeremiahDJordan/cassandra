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
import java.util.Arrays;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.postings.IntArrayPostingList;
import org.apache.cassandra.io.util.FileUtils;

/**
 * The rows of one key.
 */
final class KeyRows implements Closeable
{
    private static final int PAGES_FOR_A_ROW = 2;

    final int count;
    final int rank;
    private final int rowCount;
    @Nullable
    private final int[] rows;
    /** For more rows than fit beside a key, but not all. */
    @Nullable
    private final RowList list;
    /** Of the hashes of the rows, if they are more than {@link SegmentWriter#MAX_ROWS_WITHOUT_SUM}, but not all or all documents. */
    private final long sum;

    KeyRows(SegmentCursor cursor, int rowCount) throws IOException
    {
        this.rowCount = rowCount;
        count = cursor.count();
        rank = cursor.rank();
        boolean isShort = count <= SegmentWriter.MAX_ROWS_IN_BLOCK;
        rows = isShort ? new int[count] : null;
        if (isShort)
            cursor.rows(rows, 0);
        sum = count > SegmentWriter.MAX_ROWS_WITHOUT_SUM && !cursor.isOfAllDocuments() ? cursor.sum() : 0;
        list = isShort || count == rowCount ? null : (RowList) cursor.postingList();
    }

    /**
     * @return whether the rows are in a list of their own or in that of all documents, so not beside the key and not all rows
     */
    boolean isListed()
    {
        return list != null;
    }

    /**
     * Must not be called if all rows or all documents have the key.
     */
    long sum() throws IOException
    {
        if (count > SegmentWriter.MAX_ROWS_WITHOUT_SUM)
            return sum;
        long added = 0;
        try (PostingList all = postings())
        {
            for (int row = all.nextPosting(); row != PostingList.END_OF_STREAM; row = all.nextPosting())
                added += SegmentWriter.hash(row);
        }
        return added;
    }

    int first() throws IOException
    {
        return rows != null ? rows[0] : list == null ? 0 : list.seek(0);
    }

    PostingList postings() throws IOException
    {
        if (rows != null)
            return new IntArrayPostingList(rows);
        return list == null ? new SegmentMatches.AllRows(rowCount) : list.copy();
    }

    /**
     * @param rowsLeft how many rows are looked for, about; for a few only their pages are read
     */
    void readAhead(double rowsLeft)
    {
        if (list != null && list.pages() <= PAGES_FOR_A_ROW * rowsLeft)
            list.readAhead();
    }

    /**
     * @param runs the rows are looked for only there
     */
    void readAhead(double rowsLeft, RowRuns runs)
    {
        if (list != null && (double) list.pages() * (runs.last() - runs.first()) / rowCount <= PAGES_FOR_A_ROW * rowsLeft)
            list.readAhead(runs.first(), runs.last());
    }

    /**
     * Asks for what {@link #contains} reads for the rows.
     */
    void askForTests(int[] rows, int size)
    {
        if (list != null)
            list.askForTests(rows, 0, size);
    }

    /**
     * Rows in ascending order are found the fastest.
     */
    boolean contains(int row) throws IOException
    {
        if (list != null)
            return list.contains(row);
        return rows == null || Arrays.binarySearch(rows, row) >= 0;
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(list);
    }
}
