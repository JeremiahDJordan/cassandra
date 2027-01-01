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

package org.apache.cassandra.index.sai.json;

import java.io.Closeable;
import java.io.IOException;

import org.apache.cassandra.io.util.FileUtils;
import org.apache.lucene.search.DocIdSetIterator;

/**
 * The rows that two sources of a view both have a part of, each with its number in both, in the order of the first source. For one thread.
 */
abstract class PairedRows implements Closeable
{
    /** In the place of no pairs. */
    static final PairedRows NONE = new OnDisk(null, null, false);

    /** Whether the part in the first source goes if both are the same. One of them has to stay, in all searches the same one. */
    final boolean isFirstLeftOut;

    /** Of the current row, {@link DocIdSetIterator#NO_MORE_DOCS} after the last one. */
    int first = -1;
    int second = -1;
    /** There is no row from this one on before the current one. */
    private int from;
    /** The row whose order with the other part is known. */
    private int ordered = -1;
    private boolean isFirstOlder;
    private boolean isSecondOlder;
    private boolean isCopy;

    PairedRows(boolean isFirstLeftOut)
    {
        this.isFirstLeftOut = isFirstLeftOut;
    }

    /**
     * @return how many rows there are at most
     */
    abstract long count();

    /**
     * Goes to the next row.
     *
     * @return false after the last one
     */
    final boolean advance() throws IOException
    {
        if (first == DocIdSetIterator.NO_MORE_DOCS)
            return false;
        from = first + 1;
        return goToNext();
    }

    abstract boolean goToNext() throws IOException;

    /**
     * Goes to the first row that isn't less than the given one of the first source, also back.
     */
    final void skipTo(int row) throws IOException
    {
        if (row >= from && row <= first)
            return;
        if (row == first + 1 && first >= 0)
        {
            advance();
            return;
        }
        from = row;
        goTo(row);
    }

    abstract void goTo(int row) throws IOException;

    /**
     * @return whether all that the first source has of the current row was written before all that the second one has, or both have the same
     */
    abstract boolean isFirstOlder() throws IOException;

    /**
     * @return the same for the second source
     */
    abstract boolean isSecondOlder() throws IOException;

    /**
     * @return {@link #isFirstOlder}, which is only found out once for a row
     */
    final boolean isOlder() throws IOException
    {
        findOrder();
        return isFirstOlder;
    }

    /**
     * @return {@link #isSecondOlder} in the same way
     */
    final boolean isNewer() throws IOException
    {
        findOrder();
        return isSecondOlder;
    }

    /**
     * @return whether both sources have the same of the row, as after an import or a stream of what the node has. Then neither is older
     */
    final boolean isCopy() throws IOException
    {
        findOrder();
        return isCopy;
    }

    private void findOrder() throws IOException
    {
        if (ordered == first)
            return;
        boolean isFirst = isFirstOlder();
        boolean isSecond = isSecondOlder();
        isCopy = isFirst && isSecond;
        isFirstOlder = isFirst && !isSecond;
        isSecondOlder = isSecond && !isFirst;
        ordered = first;
    }

    @Override
    public void close()
    {
    }

    /**
     * Of two segments, whose lists were written by one comparison and have the same rows.
     */
    static final class OnDisk extends PairedRows
    {
        private final SharedRowsFile.Rows ofFirst;
        private final SharedRowsFile.Rows ofSecond;

        OnDisk(SharedRowsFile.Rows ofFirst, SharedRowsFile.Rows ofSecond, boolean isFirstLeftOut)
        {
            super(isFirstLeftOut);
            this.ofFirst = ofFirst;
            this.ofSecond = ofSecond;
        }

        @Override
        long count()
        {
            return ofFirst.count();
        }

        @Override
        boolean goToNext() throws IOException
        {
            if (first == DocIdSetIterator.NO_MORE_DOCS)
                return false;
            int next = first < 0 ? 0 : ofFirst.position + 1;
            if (first < 0 || next == ofFirst.size)
                return goToPlace(first < 0 ? 0 : ofFirst.place() + 1);
            ofFirst.position = ofSecond.position = next;
            first = ofFirst.rows[next];
            second = ofSecond.rows[next];
            return true;
        }

        private boolean goToPlace(int place) throws IOException
        {
            boolean isThere = ofFirst.goTo(place);
            if (isThere != ofSecond.goTo(place))
                throw new IllegalStateException("The lists of two segments have different rows");
            first = isThere ? ofFirst.rows[ofFirst.position] : DocIdSetIterator.NO_MORE_DOCS;
            second = isThere ? ofSecond.rows[ofSecond.position] : DocIdSetIterator.NO_MORE_DOCS;
            return isThere;
        }

        @Override
        void goTo(int row) throws IOException
        {
            if (ofFirst.firstFrom(row) != DocIdSetIterator.NO_MORE_DOCS)
                goToPlace(ofFirst.place());
            else
                first = second = DocIdSetIterator.NO_MORE_DOCS;
        }

        @Override
        boolean isFirstOlder() throws IOException
        {
            return ofFirst.isOlder();
        }

        @Override
        boolean isSecondOlder() throws IOException
        {
            return ofSecond.isOlder();
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(ofFirst);
            FileUtils.closeQuietly(ofSecond);
        }
    }
}
