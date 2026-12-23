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
    final List<ColumnMetadata> columns;
    /// The layout of `TRIE_ROWS` results and the id of their metadata, or null if they cannot be returned in that format.
    @Nullable
    final TrieLayoutDescriptor layout;
    @Nullable
    final MD5Digest resultMetadataId;

    private TrieProjection(List<ColumnMetadata> columns, @Nullable TrieLayoutDescriptor layout, @Nullable MD5Digest resultMetadataId)
    {
        this.columns = columns;
        this.layout = layout;
        this.resultMetadataId = resultMetadataId;
    }

    /// Returns null if the selection is not one of plain columns.
    @Nullable
    public static TrieProjection of(TableMetadata table, Selection selection)
    {
        List<ColumnMetadata> columns = selection.tryExtractPlainProjectedColumns();
        if (columns == null)
            return null;
        TrieLayoutDescriptor layout = TrieLayoutDescriptor.from(table, columns);
        if (layout == null)
            return new TrieProjection(columns, null, null);
        return new TrieProjection(columns, layout, layout.computeResultMetadataId(selection.getResultMetadata().getResultMetadataId()));
    }
}
