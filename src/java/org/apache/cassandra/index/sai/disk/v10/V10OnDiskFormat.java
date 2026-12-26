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

package org.apache.cassandra.index.sai.disk.v10;

import java.io.IOException;
import java.util.EnumSet;
import java.util.Set;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.v1.IndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.PerIndexFiles;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v9.V9OnDiskFormat;
import org.apache.cassandra.index.sai.utils.TypeUtil;

/**
 * SAI on-disk format version JA. Extends {@link V9OnDiskFormat} to preserve primary key maps,
 * vector graphs, and BM25 document lengths while replacing literal tries and 1D numeric BKD trees
 * with a unified shortest-prefix compact trie over two-section leaf blocks and hybrid SIMD-BP128 postings.
 */
public class V10OnDiskFormat extends V9OnDiskFormat
{
    private static final Set<IndexComponentType> NUMERIC_COMPONENTS = EnumSet.of(IndexComponentType.COLUMN_COMPLETION_MARKER,
                                                                                 IndexComponentType.META,
                                                                                 IndexComponentType.TERMS_DATA,
                                                                                 IndexComponentType.POSTING_LISTS);

    public static final V10OnDiskFormat instance = new V10OnDiskFormat();

    protected V10OnDiskFormat()
    {
    }

    @Override
    public Set<IndexComponentType> perIndexComponentTypes(AbstractType<?> validator)
    {
        if (validator.isVector() || TypeUtil.isLiteral(validator))
            return super.perIndexComponentTypes(validator);
        return NUMERIC_COMPONENTS;
    }

    @Override
    public IndexSearcher newIndexSearcher(SSTableContext sstableContext,
                                          IndexContext indexContext,
                                          PerIndexFiles indexFiles,
                                          SegmentMetadata segmentMetadata) throws IOException
    {
        if (indexContext.isVector())
            return super.newIndexSearcher(sstableContext, indexContext, indexFiles, segmentMetadata);
        if (indexContext.isLiteral())
            return new V10LiteralIndexSearcher(sstableContext, indexFiles, segmentMetadata, indexContext);
        return new V10NumericIndexSearcher(sstableContext.primaryKeyMapFactory(), indexFiles, segmentMetadata, indexContext);
    }
}
