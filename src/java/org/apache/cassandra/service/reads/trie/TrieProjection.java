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

package org.apache.cassandra.service.reads.trie;

import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.selection.Selection;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.messages.TrieLayoutDescriptor;
import org.apache.cassandra.utils.MD5Digest;

/// What the results of a selection of plain columns have in common, which a [Selection] keeps for its next executions.
public final class TrieProjection
{
    private final TableMetadata table;
    @Nullable
    private final MD5Digest selectionMetadataId;
    final List<ColumnMetadata> columns;
    /// How often the column is selected that is selected most often.
    final int duplicateFactor;
    /// Null until it is needed, as only `TRIE_ROWS` results have a layout.
    @Nullable
    private volatile Layout layout;

    /// The layout of `TRIE_ROWS` results and the id of their metadata, or nulls if they cannot be returned in that format.
    private static final class Layout
    {
        @Nullable
        final TrieLayoutDescriptor descriptor;
        @Nullable
        final MD5Digest resultMetadataId;

        Layout(@Nullable TrieLayoutDescriptor descriptor, @Nullable MD5Digest resultMetadataId)
        {
            this.descriptor = descriptor;
            this.resultMetadataId = resultMetadataId;
        }
    }

    private TrieProjection(TableMetadata table, List<ColumnMetadata> columns, @Nullable MD5Digest selectionMetadataId)
    {
        this.table = table;
        this.columns = columns;
        this.selectionMetadataId = selectionMetadataId;
        this.duplicateFactor = computeDuplicateFactor(columns);
    }

    /// Returns null if the selection is not one of plain columns.
    @Nullable
    public static TrieProjection of(TableMetadata table, Selection selection)
    {
        List<ColumnMetadata> columns = selection.tryExtractPlainProjectedColumns();
        return columns == null ? null : new TrieProjection(table, columns, selection.getResultMetadata().getResultMetadataId());
    }

    private Layout layout()
    {
        Layout current = layout;
        if (current == null)
        {
            TrieLayoutDescriptor descriptor = TrieReadEligibility.hasExactOss50KeyTypes(table) ? TrieLayoutDescriptor.from(table, columns) : null;
            layout = current = new Layout(descriptor, descriptor == null ? null : descriptor.computeResultMetadataId(selectionMetadataId));
        }
        return current;
    }

    boolean canReturnTrieRows()
    {
        return layout().descriptor != null;
    }

    @Nullable
    TrieLayoutDescriptor layoutDescriptor()
    {
        return layout().descriptor;
    }

    @Nullable
    MD5Digest resultMetadataId()
    {
        return layout().resultMetadataId;
    }

    private static int computeDuplicateFactor(List<ColumnMetadata> columns)
    {
        int factor = 1;
        for (int i = 0; i < columns.size(); i++)
        {
            ColumnMetadata column = columns.get(i);
            if (column.isStatic() || column.isRegular())
                factor = Math.max(factor, Collections.frequency(columns, column));
        }
        return factor;
    }
}
