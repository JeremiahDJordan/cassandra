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

package org.apache.cassandra.db.rows;

import java.nio.ByteBuffer;

import javax.annotation.Nullable;

import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

/// The columns of the rows of a trie by the index that leads to them.
public final class ColumnsByIndex
{
    private final ColumnMetadata[] statics;
    private final ColumnMetadata[] regulars;
    private final boolean hasComplex;

    private ColumnsByIndex(ColumnMetadata[] statics, ColumnMetadata[] regulars)
    {
        this.statics = statics;
        this.regulars = regulars;
        this.hasComplex = hasComplex(statics) || hasComplex(regulars);
    }

    /// Columns with the indexes they have in `columns`.
    public static ColumnsByIndex of(RegularAndStaticColumns columns)
    {
        return new ColumnsByIndex(byIndex(columns.statics, null), byIndex(columns.regulars, null));
    }

    /// Columns with the given indexes, which are negative for those that are not in the trie.
    public static ColumnsByIndex of(RegularAndStaticColumns columns, int[] staticIndexes, int[] regularIndexes)
    {
        return new ColumnsByIndex(byIndex(columns.statics, staticIndexes), byIndex(columns.regulars, regularIndexes));
    }

    /// Columns of `metadata` by their names, with the given indexes. Names it does not have are left out.
    public static ColumnsByIndex of(TableMetadata metadata, ByteBuffer[] staticNames, int[] staticIndexes, ByteBuffer[] regularNames, int[] regularIndexes)
    {
        return new ColumnsByIndex(byIndex(metadata, staticNames, staticIndexes), byIndex(metadata, regularNames, regularIndexes));
    }

    private static ColumnMetadata[] byIndex(TableMetadata metadata, ByteBuffer[] names, int[] indexes)
    {
        int size = 0;
        for (int index : indexes)
            size = Math.max(size, index + 1);
        ColumnMetadata[] byIndex = new ColumnMetadata[size];
        for (int i = 0; i < names.length; i++)
        {
            if (indexes[i] >= 0)
                byIndex[indexes[i]] = metadata.getColumn(names[i]);
        }
        return byIndex;
    }

    private static ColumnMetadata[] byIndex(Columns columns, @Nullable int[] indexes)
    {
        int size = columns.size();
        if (indexes != null)
        {
            size = 0;
            for (int index : indexes)
                size = Math.max(size, index + 1);
        }
        ColumnMetadata[] byIndex = new ColumnMetadata[size];
        int i = 0;
        for (ColumnMetadata column : columns)
        {
            int index = indexes != null ? indexes[i] : i;
            if (index >= 0)
                byIndex[index] = column;
            i++;
        }
        return byIndex;
    }

    private static boolean hasComplex(ColumnMetadata[] columns)
    {
        for (ColumnMetadata column : columns)
        {
            if (column != null && column.isComplex())
                return true;
        }
        return false;
    }

    public boolean hasComplex()
    {
        return hasComplex;
    }

    /// The column with the given index if it is a complex one, or null.
    @Nullable
    public ColumnMetadata complex(boolean isStatic, int index)
    {
        ColumnMetadata[] columns = isStatic ? statics : regulars;
        ColumnMetadata column = index >= 0 && index < columns.length ? columns[index] : null;
        return column != null && column.isComplex() ? column : null;
    }
}
