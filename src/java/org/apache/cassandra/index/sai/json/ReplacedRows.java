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

import java.io.IOException;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.RowTest;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.SparseFixedBitSet;

/**
 * The rows of a source whose value of some columns can have been changed by another source that has a part of them, too.
 */
final class ReplacedRows implements RowChanges
{
    private static final int ROWS_BETWEEN_CHECKS = 1024;

    /** A word and its array, in a sparse set. */
    private static final int MAX_BYTES_OF_A_ROW = 24;

    /** What another part of a row can do to the value of a column. */
    enum Kind
    {
        /** It has another value in its place or deletes it. */
        WHOLE,
        /** As for a whole column, but of an entry of a map or a field of a type. Of a deletion in the column nobody knows what it deletes, if it isn't of all. */
        ENTRY,
        /** It adds elements, or deletes some or all of them. */
        ELEMENTS,
        /** What the row has can only be told from both together. */
        IN_PARTS,
        /** Of the row itself, which is there as long as its marker or a value is. */
        ROW,
        /** Of the row itself, where only its deletions matter. */
        DELETED
    }

    /**
     * The rows of a source with something of the columns, {@code null} for none.
     */
    static final class Parts
    {
        /** Those that can lose something. */
        private final RowTest losing;
        /** Those that take all away from an older part. */
        @Nullable
        private final RowTest replacing;
        /** Those that can take something away from a part that isn't newer. */
        private final RowTest changing;
        /** Those that can add something to a newer part. */
        @Nullable
        private final RowTest adding;
        /** Those that only the deletion of the row can take something away from. */
        @Nullable
        private final RowTest firm;
        /** Those with such a deletion. */
        @Nullable
        private final RowTest deleting;

        Parts(RowTest losing, @Nullable RowTest replacing, RowTest changing, @Nullable RowTest adding)
        {
            this(losing, replacing, changing, adding, null, null);
        }

        Parts(RowTest losing, @Nullable RowTest replacing, RowTest changing, @Nullable RowTest adding, @Nullable RowTest firm, @Nullable RowTest deleting)
        {
            this.losing = losing;
            this.replacing = replacing;
            this.changing = changing;
            this.adding = adding;
            this.firm = firm;
            this.deleting = deleting;
        }

        private boolean canChange(int row, Parts others, int other) throws IOException
        {
            return firm != null && firm.contains(row) ? others.deleting.contains(other) : others.changing.contains(other);
        }
    }

    /**
     * What one source does to another, found out for each row that is asked for.
     */
    static final class OneByOne implements RowChanges
    {
        private final PairedRows rows;
        private final Parts parts;
        private final Parts others;
        private int row = -1;
        private boolean isReplaced;
        private boolean isInDoubt;

        /**
         * @param rows closed by the caller, who can use it as well
         * @param parts of the first source, which can lose something
         */
        OneByOne(PairedRows rows, Parts parts, Parts others)
        {
            this.rows = rows;
            this.parts = parts;
            this.others = others;
        }

        private void find(int asked) throws IOException
        {
            if (asked == row)
                return;
            row = asked;
            isReplaced = isInDoubt = false;
            rows.skipTo(asked);
            if (rows.first != asked || !parts.losing.contains(asked))
                return;
            if (rows.isCopy())
            {
                isReplaced = rows.isFirstLeftOut;
                return;
            }
            boolean isOlder = rows.isOlder();
            isReplaced = ReplacedRows.isReplaced(others, rows.second, isOlder);
            isInDoubt = !isReplaced && ReplacedRows.isInDoubt(asked, parts, rows.second, others, !isOlder && rows.isNewer());
        }

        @Override
        public boolean isReplaced(int row) throws IOException
        {
            find(row);
            return isReplaced;
        }

        @Override
        public boolean isInDoubt(int row) throws IOException
        {
            find(row);
            return isInDoubt;
        }
    }

    /** {@code null} if there are none. */
    @Nullable
    final BitSet replaced;
    /** Those that the times of the parts don't decide, or that only both parts together tell about. {@code null} if there are none. */
    @Nullable
    final BitSet inDoubt;

    private ReplacedRows(@Nullable FixedBitSet replaced, @Nullable FixedBitSet inDoubt)
    {
        this.replaced = compactIfAny(replaced);
        this.inDoubt = compactIfAny(inDoubt);
    }

    @Nullable
    private static BitSet compactIfAny(@Nullable FixedBitSet rows)
    {
        return rows == null || rows.nextSetBit(0) == DocIdSetIterator.NO_MORE_DOCS ? null : compact(rows);
    }

    /**
     * @return the same rows in less memory if there are few
     */
    static BitSet compact(FixedBitSet rows)
    {
        if (rows.cardinality() > rows.length() / Long.SIZE)
            return rows;
        SparseFixedBitSet sparse = new SparseFixedBitSet(rows.length());
        for (int row = rows.nextSetBit(0); row < rows.length(); row = row + 1 < rows.length() ? rows.nextSetBit(row + 1) : rows.length())
            sparse.set(row);
        return sparse;
    }

    /**
     * @param pairs which are closed
     * @param rowsOfFirst how many rows the first source has, not only shared ones
     * @return the rows of the first source and those of the second one
     */
    static ReplacedRows[] of(PairedRows pairs, Parts first, int rowsOfFirst, Parts second, int rowsOfSecond, SearchLimit work) throws IOException
    {
        FixedBitSet[] replaced = new FixedBitSet[2];
        FixedBitSet[] inDoubt = new FixedBitSet[2];
        try (PairedRows rows = pairs)
        {
            for (int i = 1; rows.advance(); i++)
            {
                if ((i & ROWS_BETWEEN_CHECKS - 1) == 0)
                    work.spend(ROWS_BETWEEN_CHECKS * SearchSteps.ENTRY);
                boolean canLose = first.losing.contains(rows.first);
                boolean canSecondLose = second.losing.contains(rows.second);
                if (!canLose && !canSecondLose)
                    continue;
                if (rows.isCopy())
                {
                    if (rows.isFirstLeftOut ? canLose : canSecondLose)
                        add(rows.isFirstLeftOut ? rows.first : rows.second, rows.isFirstLeftOut ? 0 : 1, rows.isFirstLeftOut ? rowsOfFirst : rowsOfSecond, replaced);
                    continue;
                }
                boolean isFirstOlder = rows.isOlder();
                boolean isSecondOlder = rows.isNewer();
                if (canLose)
                    add(rows.first, first, rows.second, second, isFirstOlder, isSecondOlder, 0, rowsOfFirst, replaced, inDoubt);
                if (canSecondLose)
                    add(rows.second, second, rows.first, first, isSecondOlder, isFirstOlder, 1, rowsOfSecond, replaced, inDoubt);
            }
        }
        return new ReplacedRows[]{ new ReplacedRows(replaced[0], inDoubt[0]), new ReplacedRows(replaced[1], inDoubt[1]) };
    }

    private static void add(int row, Parts parts, int other, Parts others, boolean isOlder, boolean isNewer, int side, int rowCount, FixedBitSet[] replaced, FixedBitSet[] inDoubt)
    throws IOException
    {
        boolean isReplaced = isReplaced(others, other, isOlder);
        if (!isReplaced && !isInDoubt(row, parts, other, others, isNewer))
            return;
        add(row, side, rowCount, isReplaced ? replaced : inDoubt);
    }

    private static void add(int row, int side, int rowCount, FixedBitSet[] found)
    {
        if (found[side] == null)
            found[side] = new FixedBitSet(Math.max(1, rowCount));
        found[side].set(row);
    }

    private static boolean isReplaced(Parts others, int other, boolean isOlder) throws IOException
    {
        return isOlder && others.replacing != null && others.replacing.contains(other);
    }

    private static boolean isInDoubt(int row, Parts parts, int other, Parts others, boolean isNewer) throws IOException
    {
        if (!isNewer)
            return parts.canChange(row, others, other);
        return others.adding != null && others.adding.contains(other) && !(parts.replacing != null && parts.replacing.contains(row));
    }

    /**
     * @param rowCount of the source
     * @return what several others did to the same source
     */
    static ReplacedRows union(List<ReplacedRows> all, int rowCount) throws IOException
    {
        FixedBitSet replaced = new FixedBitSet(Math.max(1, rowCount));
        FixedBitSet inDoubt = new FixedBitSet(Math.max(1, rowCount));
        for (ReplacedRows rows : all)
        {
            if (rows.replaced != null)
                replaced.or(new BitSetIterator(rows.replaced, 0));
            if (rows.inDoubt != null)
                inDoubt.or(new BitSetIterator(rows.inDoubt, 0));
        }
        inDoubt.andNot(replaced);
        return new ReplacedRows(replaced, inDoubt);
    }

    /**
     * @return what the rows of one source can take at most if so many are shared
     */
    static long mostBytes(long shared, int rowCount)
    {
        return 2 * Math.min(shared * MAX_BYTES_OF_A_ROW, rowCount / Byte.SIZE) + 2L * rowCount / Long.SIZE;
    }

    boolean isEmpty()
    {
        return replaced == null && inDoubt == null;
    }

    @Override
    public boolean isReplaced(int row)
    {
        return replaced != null && replaced.get(row);
    }

    @Override
    public boolean isInDoubt(int row)
    {
        return inDoubt != null && inDoubt.get(row);
    }

    long bytes()
    {
        return (replaced == null ? 0 : replaced.ramBytesUsed()) + (inDoubt == null ? 0 : inDoubt.ramBytesUsed());
    }
}
