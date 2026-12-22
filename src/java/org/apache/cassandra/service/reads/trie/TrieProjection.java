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

/// What the `TRIE_ROWS` results of a selection have in common, which a [Selection] keeps for its next executions.
public final class TrieProjection
{
    final List<ColumnMetadata> columns;
    final TrieLayoutDescriptor layout;
    final MD5Digest resultMetadataId;

    private TrieProjection(List<ColumnMetadata> columns, TrieLayoutDescriptor layout, MD5Digest resultMetadataId)
    {
        this.columns = columns;
        this.layout = layout;
        this.resultMetadataId = resultMetadataId;
    }

    /// Returns null if the selection cannot be returned as `TRIE_ROWS`.
    @Nullable
    public static TrieProjection of(TableMetadata table, Selection selection)
    {
        List<ColumnMetadata> columns = selection.tryExtractPlainProjectedColumns();
        if (columns == null)
            return null;
        TrieLayoutDescriptor layout = TrieLayoutDescriptor.from(table, columns);
        if (layout == null)
            return null;
        return new TrieProjection(columns, layout, layout.computeResultMetadataId(selection.getResultMetadata().getResultMetadataId()));
    }
}
