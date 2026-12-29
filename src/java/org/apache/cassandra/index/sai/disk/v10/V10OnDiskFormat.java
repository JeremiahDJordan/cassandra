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
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.EnumSet;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.NumberType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.v1.IndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.PerIndexFiles;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.disk.v9.V9OnDiskFormat;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.PageCheck;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/**
 * SAI on-disk format version JA. Extends {@link V9OnDiskFormat} to preserve primary key maps,
 * vector graphs, and BM25 document lengths on BM25-eligible literal indexes while replacing literal
 * tries and 1D numeric BKD trees with a unified page-aligned trie over self-framing two-section leaf
 * blocks and streaming PFOR-128 postings with inline per-page CRC32C verification.
 */
public class V10OnDiskFormat extends V9OnDiskFormat
{
    private static final Set<IndexComponentType> CORE_COMPONENTS = EnumSet.of(IndexComponentType.COLUMN_COMPLETION_MARKER,
                                                                              IndexComponentType.META,
                                                                              IndexComponentType.TERMS_DATA,
                                                                              IndexComponentType.POSTING_LISTS);

    private static final Set<IndexComponentType> LITERAL_BM25_COMPONENTS = EnumSet.of(IndexComponentType.COLUMN_COMPLETION_MARKER,
                                                                                      IndexComponentType.META,
                                                                                      IndexComponentType.TERMS_DATA,
                                                                                      IndexComponentType.POSTING_LISTS,
                                                                                      IndexComponentType.DOC_LENGTHS);

    public static final V10OnDiskFormat instance = new V10OnDiskFormat();
    public static final String EXACT_COUNT = "exact_count";

    public static boolean supportsCount(IndexContext context)
    {
        AbstractType<?> type = context.getValidator();
        return CassandraRelevantProperties.SAI_ENABLE_COUNT_PUSHDOWN.getBoolean()
               && context.getDefinition().isRegular() && !context.isCollection() && !context.isAnalyzed()
               && (TypeUtil.isUTF8OrAscii(type) || TypeUtil.isBytes(type)
                   || (type instanceof NumberType && !TypeUtil.supportsRounding(type) && !type.isCounter()));
    }

    // CQL compares all NaNs as equal, but JA orders their bit patterns separately.
    public static boolean hasExactOrder(AbstractType<?> type, ByteBuffer value)
    {
        if (!value.hasRemaining())
            return false;
        if (type == FloatType.instance)
            return !Float.isNaN(value.getFloat(value.position()));
        if (type == DoubleType.instance)
            return !Double.isNaN(value.getDouble(value.position()));
        return true;
    }

    protected V10OnDiskFormat()
    {
    }

    /**
     * Single eligibility predicate for BM25 document lengths and term frequencies in format JA.
     */
    public static boolean supportsBM25(IndexContext indexContext)
    {
        return indexContext.isLiteral() && indexContext.isAnalyzed() && !indexContext.isCollection();
    }

    @Override
    public Set<IndexComponentType> perIndexComponentTypes(IndexContext indexContext)
    {
        if (indexContext.isVector())
            return super.perIndexComponentTypes(indexContext);
        return supportsBM25(indexContext) ? LITERAL_BM25_COMPONENTS : CORE_COMPONENTS;
    }

    @Override
    public Set<IndexComponentType> perIndexComponentTypes(AbstractType<?> validator)
    {
        if (validator.isVector())
            return super.perIndexComponentTypes(validator);
        return TypeUtil.isLiteral(validator) ? LITERAL_BM25_COMPONENTS : CORE_COMPONENTS;
    }

    @Override
    public int openFilesPerIndex(IndexContext indexContext)
    {
        if (indexContext.isVector())
            return super.openFilesPerIndex(indexContext);
        return supportsBM25(indexContext) ? 3 : 2;
    }

    @Override
    public ByteOrder byteOrderFor(IndexComponentType indexComponentType, IndexContext context)
    {
        if ((context == null || !context.isVector())
            && (indexComponentType == IndexComponentType.TERMS_DATA || indexComponentType == IndexComponentType.POSTING_LISTS))
            return ByteOrder.BIG_ENDIAN;
        return super.byteOrderFor(indexComponentType, context);
    }

    @Override
    @Nullable
    public PageCheck pageCheckFor(IndexComponentType component, @Nullable IndexContext context, File file)
    {
        if (context != null && context.isVector())
            return null;
        if (component == IndexComponentType.TERMS_DATA || component == IndexComponentType.POSTING_LISTS)
            return V10PageChecksums.pageCheck(file);
        return null;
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

    @Override
    public ByteBuffer decodeFromTrie(ByteComparable value, AbstractType<?> type)
    {
        return TypeUtil.isLiteral(type) && !TypeUtil.isComposite(type)
               ? ByteBuffer.wrap(ByteSourceInverse.readBytes(value.asComparableBytes(ByteComparable.Version.OSS50)))
               : TypeUtil.fromComparableBytes(value, type, ByteComparable.Version.OSS50);
    }

    /**
     * Opens a {@link V10DictionaryReader} for the given segment, closing handles on any failure.
     */
    public static V10DictionaryReader openDictionaryReader(IndexContext indexContext,
                                                           PerIndexFiles perIndexFiles,
                                                           SegmentMetadata segmentMetadata) throws IOException
    {
        IndexComponents.ForRead perIndexComponents = perIndexFiles.usedPerIndexComponents();
        ByteComparable.Version encodingVersion = perIndexComponents.byteComparableVersionFor(IndexComponentType.TERMS_DATA);
        SegmentMetadata.ComponentMetadata termsMeta = segmentMetadata.componentMetadatas.get(IndexComponentType.TERMS_DATA);
        FileHandle termsHandle = perIndexFiles.termsData();
        FileHandle postingsHandle;
        try
        {
            postingsHandle = perIndexFiles.postingLists();
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(termsHandle);
            throw t;
        }
        return new V10DictionaryReader(indexContext, termsHandle, postingsHandle, termsMeta, encodingVersion);
    }
}
