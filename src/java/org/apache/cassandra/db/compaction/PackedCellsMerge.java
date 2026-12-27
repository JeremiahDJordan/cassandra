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

package org.apache.cassandra.db.compaction;

import java.util.Collection;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Cells;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.FastByteOperations;

/// What the sources of a merge have in a complex column of a row if some of them have it as [PackedCells].
final class PackedCellsMerge
{
    private final PackedCells[] sources;
    /// Whether another source has the cells of the column in a branch below it.
    final boolean hasBranch;
    /// The newest deletion of the column that a source has with its packed cells, or [DeletionTime#LIVE].
    final DeletionTime deletion;

    private PackedCellsMerge(PackedCells[] sources, boolean hasBranch)
    {
        this.sources = sources;
        this.hasBranch = hasBranch;
        DeletionTime newest = DeletionTime.LIVE;
        for (PackedCells source : sources)
            newest = DeletionTime.merge(newest, source.deletion());
        this.deletion = newest;
    }

    static boolean isPacked(Object content)
    {
        return content instanceof PackedCells || content instanceof PackedCellsMerge;
    }

    /// Adds the content `b` of a column to `a`. At least one of them [is packed][#isPacked], and otherwise it is the marker of
    /// a complex column.
    static PackedCellsMerge of(Object a, Object b)
    {
        int countOfA = count(a);
        PackedCells[] sources = new PackedCells[countOfA + count(b)];
        copySources(a, sources, 0);
        copySources(b, sources, countOfA);
        return new PackedCellsMerge(sources, hasBranch(a) || hasBranch(b));
    }

    /// The merge of all `contents` of a column, as above.
    static PackedCellsMerge of(Collection<Object> contents)
    {
        int count = 0;
        boolean hasBranch = false;
        for (Object content : contents)
        {
            count += count(content);
            hasBranch |= hasBranch(content);
        }
        PackedCells[] sources = new PackedCells[count];
        int offset = 0;
        for (Object content : contents)
        {
            copySources(content, sources, offset);
            offset += count(content);
        }
        return new PackedCellsMerge(sources, hasBranch);
    }

    /// The content of a column in a merge of which only one source has it.
    static PackedCellsMerge of(Object content)
    {
        return content instanceof PackedCells ? new PackedCellsMerge(new PackedCells[]{ (PackedCells) content }, hasBranch(content))
                                              : (PackedCellsMerge) content;
    }

    private static int count(Object content)
    {
        return content instanceof PackedCells ? 1 : content instanceof PackedCellsMerge ? ((PackedCellsMerge) content).sources.length : 0;
    }

    private static boolean hasBranch(Object content)
    {
        if (content instanceof PackedCellsMerge)
            return ((PackedCellsMerge) content).hasBranch;
        return !(content instanceof PackedCells) || ((PackedCells) content).count() == 0;
    }

    private static void copySources(Object content, PackedCells[] to, int offset)
    {
        if (content instanceof PackedCells)
            to[offset] = (PackedCells) content;
        else if (content instanceof PackedCellsMerge)
            System.arraycopy(((PackedCellsMerge) content).sources, 0, to, offset, ((PackedCellsMerge) content).sources.length);
    }

    /// What `covering` does not delete.
    static Object deletedBy(Object content, DeletionTime covering)
    {
        if (content instanceof PackedCells)
            return ((PackedCells) content).deletedBy(covering);
        PackedCellsMerge merge = (PackedCellsMerge) content;
        PackedCells[] remaining = new PackedCells[merge.sources.length];
        for (int i = 0; i < remaining.length; i++)
            remaining[i] = merge.sources[i].deletedBy(covering);
        return new PackedCellsMerge(remaining, merge.hasBranch);
    }

    /// The cells if a single source has the column and all of its cells are live and have the times of its row, otherwise null.
    @Nullable
    PackedCells onlySourceWithRowTimes()
    {
        return sources.length == 1 && !hasBranch && sources[0].onlyRowTimes() != null ? sources[0] : null;
    }

    Walk walk(ColumnMetadata column)
    {
        PackedCells[] remaining = sources;
        if (!deletion.isLive() && sources.length > 1)
        {
            remaining = new PackedCells[sources.length];
            for (int i = 0; i < sources.length; i++)
                remaining[i] = sources[i].deletedUpTo(deletion.markedForDeleteAt());
        }
        return new Walk(remaining, PackedCells.pathType(column));
    }

    /// Goes through the merged cells that are not deleted by [#deletion] in the order of their paths.
    static final class Walk
    {
        /// Those that are not at their end, of which the first `matching` are at the lowest path.
        private final PackedCells.Reader[] readers;
        private final AbstractType<?> pathType;
        private int active;
        private int matching;
        private PackedCells.Reader current;

        private Walk(PackedCells[] sources, AbstractType<?> pathType)
        {
            this.pathType = pathType;
            this.readers = new PackedCells.Reader[sources.length];
            for (PackedCells source : sources)
            {
                PackedCells.Reader reader = source.reader();
                if (reader.next())
                    readers[active++] = reader;
            }
        }

        /// Goes to the next cell and returns it, or null if there are no more. It is valid until this is called again.
        @Nullable
        PackedCells.Reader next()
        {
            for (int i = matching - 1; i >= 0; i--)
            {
                if (!readers[i].next())
                    readers[i] = readers[--active];
            }
            matching = 0;
            if (active == 0)
                return null;
            if (active == 1)
            {
                matching = 1;
                return readers[0];
            }

            matching = 1;
            for (int i = 1; i < active; i++)
            {
                int comparison = compare(readers[i], readers[0]);
                if (comparison > 0)
                    continue;
                if (comparison < 0)
                    matching = 0;
                PackedCells.Reader reader = readers[i];
                readers[i] = readers[matching];
                readers[matching++] = reader;
            }
            current = readers[0];
            if (matching > 1)
                reconcile();
            return current;
        }

        private void reconcile()
        {
            CellData<?, ?> cell = readers[0].cell();
            for (int i = 1; i < matching; i++)
            {
                CellData<?, ?> other = readers[i].cell();
                CellData<?, ?> reconciled = Cells.<CellData>reconcile(cell, other);
                if (reconciled == other)
                {
                    cell = other;
                    current = readers[i];
                }
            }
        }

        private int compare(PackedCells.Reader a, PackedCells.Reader b)
        {
            return pathType.isByteOrderComparable
                   ? FastByteOperations.compareUnsigned(a.data().array(), a.data().arrayOffset() + a.pathStart, a.pathLength,
                                                        b.data().array(), b.data().arrayOffset() + b.pathStart, b.pathLength)
                   : pathType.compare(a.path(), b.path());
        }
    }
}
