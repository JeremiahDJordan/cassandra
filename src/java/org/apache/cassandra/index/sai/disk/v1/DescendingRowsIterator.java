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

package org.apache.cassandra.index.sai.disk.v1;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.RowIdWithByteComparable;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.AbstractGuavaIterator;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/**
 * Iterates the rows of a numeric tree by descending term, with the rows of a term in ascending order. A backward scan
 * of the tree gives the rows of a term in descending order, so they are sorted in memory. If the term has too many rows
 * for that, a forward scan of the term reads them.
 */
public abstract class DescendingRowsIterator extends AbstractGuavaIterator<RowIdWithByteComparable> implements CloseableIterator<RowIdWithByteComparable>
{
    private static final int MAX_SORTED_ROWS = 1024;

    private final Orderer orderer;
    private final int resumeRow;

    private CloseableIterator<RowIdWithByteComparable> scan;
    private RowIdWithByteComparable nextInScan;

    private ByteComparable term;
    private CloseableIterator<RowIdWithByteComparable> termRows;
    private final int[] sortedRows = new int[MAX_SORTED_ROWS];
    private int sortedCount;
    private int sortedIndex;

    /**
     * @param resumeRow the first row to return of the term that the page resumes from
     */
    protected DescendingRowsIterator(Orderer orderer, int resumeRow)
    {
        this.orderer = orderer;
        this.resumeRow = resumeRow;
    }

    /** The rows of the terms below the given one, or of all the terms of the page if it is null, in descending order. */
    protected abstract CloseableIterator<RowIdWithByteComparable> scanBelow(@Nullable ByteComparable term) throws IOException;

    /** The rows of the term from the given one, in ascending order. */
    protected abstract CloseableIterator<RowIdWithByteComparable> rowsOf(ByteComparable term, int firstRow) throws IOException;

    @Override
    protected RowIdWithByteComparable computeNext()
    {
        try
        {
            if (scan == null)
                openScan();

            while (true)
            {
                if (sortedIndex < sortedCount)
                    return new RowIdWithByteComparable(sortedRows[sortedIndex++], term);

                if (termRows != null)
                {
                    if (termRows.hasNext())
                        return termRows.next();
                    termRows.close();
                    termRows = null;
                    openScan();
                }

                if (nextInScan == null)
                    return endOfData();
                readTerm();
            }
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private void readTerm() throws IOException
    {
        term = nextInScan.term();
        int firstRow = orderer.isResumeTerm(term) ? resumeRow : 0;
        sortedCount = 0;
        sortedIndex = 0;
        do
        {
            // The rest of the rows of the term are before the first one.
            if (nextInScan.getSegmentRowId() < firstRow)
            {
                openScan();
                break;
            }
            if (sortedCount == MAX_SORTED_ROWS)
            {
                sortedCount = 0;
                termRows = rowsOf(term, firstRow);
                return;
            }
            sortedRows[sortedCount++] = nextInScan.getSegmentRowId();
            advanceScan();
        }
        while (nextInScan != null && orderer.compareTerms(term, nextInScan.term()) == 0);
        Arrays.sort(sortedRows, 0, sortedCount);
    }

    private void openScan() throws IOException
    {
        FileUtils.closeQuietly(scan);
        scan = null;
        scan = scanBelow(term);
        advanceScan();
    }

    private void advanceScan()
    {
        nextInScan = scan.hasNext() ? scan.next() : null;
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(scan, termRows);
    }
}
