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
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.NumberType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.disk.PerSSTableWriter;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.IndexInput;
import org.apache.cassandra.index.sai.disk.v1.IndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.MetadataSource;
import org.apache.cassandra.index.sai.disk.v1.PerIndexFiles;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentMeta;
import org.apache.cassandra.index.sai.disk.v9.V9OnDiskFormat;
import org.apache.cassandra.index.sai.disk.v9.V9RowAwarePrimaryKeyFactory;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.PageCheck;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.lucene.index.CorruptIndexException;

/**
 * SAI on-disk format version JA. Extends {@link V9OnDiskFormat} to preserve primary key maps,
 * vector graphs, and BM25 document lengths on BM25-eligible literal indexes while replacing literal
 * tries and 1D numeric BKD trees with a unified page-aligned trie over self-framing two-section leaf
 * blocks and streaming PFOR-128 postings protected by out-of-line per-page {@link PageChecksums}.
 */
public class V10OnDiskFormat extends V9OnDiskFormat
{
    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    @VisibleForTesting
    protected static final Set<IndexComponentType> SKINNY_PER_SSTABLE_COMPONENTS = EnumSet.of(IndexComponentType.GROUP_COMPLETION_MARKER,
                                                                                              IndexComponentType.GROUP_META,
                                                                                              IndexComponentType.GROUP_PAGE_CHECKSUMS,
                                                                                              IndexComponentType.ROW_TO_TOKEN,
                                                                                              IndexComponentType.PARTITION_KEY_BLOCKS,
                                                                                              IndexComponentType.PARTITION_KEY_BLOCK_OFFSETS);

    @VisibleForTesting
    protected static final Set<IndexComponentType> WIDE_PER_SSTABLE_COMPONENTS = EnumSet.of(IndexComponentType.GROUP_COMPLETION_MARKER,
                                                                                            IndexComponentType.GROUP_META,
                                                                                            IndexComponentType.GROUP_PAGE_CHECKSUMS,
                                                                                            IndexComponentType.PARTITION_TO_TOKEN,
                                                                                            IndexComponentType.ROW_TO_PARTITION,
                                                                                            IndexComponentType.PARTITION_TO_START_ROW,
                                                                                            IndexComponentType.PARTITION_KEY_BLOCKS,
                                                                                            IndexComponentType.PARTITION_KEY_BLOCK_OFFSETS,
                                                                                            IndexComponentType.CLUSTERING_KEY_BLOCKS,
                                                                                            IndexComponentType.CLUSTERING_KEY_BLOCK_OFFSETS);

    private static final Set<IndexComponentType> CORE_COMPONENTS = EnumSet.of(IndexComponentType.COLUMN_COMPLETION_MARKER,
                                                                              IndexComponentType.META,
                                                                              IndexComponentType.TERMS_DATA,
                                                                              IndexComponentType.POSTING_LISTS,
                                                                              IndexComponentType.PAGE_CHECKSUMS);

    private static final Set<IndexComponentType> LITERAL_BM25_COMPONENTS = EnumSet.of(IndexComponentType.COLUMN_COMPLETION_MARKER,
                                                                                      IndexComponentType.META,
                                                                                      IndexComponentType.TERMS_DATA,
                                                                                      IndexComponentType.POSTING_LISTS,
                                                                                      IndexComponentType.PAGE_CHECKSUMS,
                                                                                      IndexComponentType.DOC_LENGTHS);

    private static final Set<IndexComponentType> LITERAL_BM25_POSITIONS_COMPONENTS = EnumSet.of(IndexComponentType.COLUMN_COMPLETION_MARKER,
                                                                                                IndexComponentType.META,
                                                                                                IndexComponentType.TERMS_DATA,
                                                                                                IndexComponentType.POSTING_LISTS,
                                                                                                IndexComponentType.POSTING_POSITIONS,
                                                                                                IndexComponentType.PAGE_CHECKSUMS,
                                                                                                IndexComponentType.DOC_LENGTHS);

    public static final V10OnDiskFormat instance = new V10OnDiskFormat();

    private static final IndexFeatureSet v10IndexFeatureSet = new IndexFeatureSet()
    {
        @Override
        public boolean isRowAware()
        {
            return true;
        }

        @Override
        public boolean hasTermsHistogram()
        {
            return true;
        }

        @Override
        public boolean usesTermsHistogramByDefault()
        {
            return true;
        }
    };

    public static final String EXACT_COUNT = "exact_count";
    public static final String NO_SHADOWED_ROWS = "no_shadowed_rows";
    public static final String NO_COVERING_DELETIONS = "no_covering_deletions";

    @Override
    public IndexFeatureSet indexFeatureSet()
    {
        return v10IndexFeatureSet;
    }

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
        if (supportsBM25(indexContext))
            return indexContext.hasPositions() ? LITERAL_BM25_POSITIONS_COMPONENTS : LITERAL_BM25_COMPONENTS;
        return CORE_COMPONENTS;
    }

    @Override
    public Set<IndexComponentType> perIndexComponentTypes(AbstractType<?> validator)
    {
        if (validator.isVector())
            return super.perIndexComponentTypes(validator);
        return TypeUtil.isLiteral(validator) ? LITERAL_BM25_POSITIONS_COMPONENTS : CORE_COMPONENTS;
    }

    @Override
    public boolean isOptionalComponent(IndexComponents.ForRead components, IndexComponentType component)
    {
        if (component != IndexComponentType.POSTING_POSITIONS)
            return false;
        IndexContext context = components.context();
        if (context != null && context.isVector())
            return false;
        if (!components.has(IndexComponentType.META))
            return false;
        try
        {
            MetadataSource source = MetadataSource.loadMetadata(components);
            V10IndexOutputs.FileLengths lengths = loadAndValidateLengths(components, source);
            if (lengths.positionsLength != 0L)
                return false;
            if (context != null)
            {
                List<SegmentMetadata> segments = SegmentMetadata.loadWithoutFullResolutionBounds(source, context);
                for (int i = 0; i < segments.size(); i++)
                {
                    SegmentMetadata segment = segments.get(i);
                    if (segment.componentMetadatas.getOptional(IndexComponentType.POSTING_POSITIONS) != null)
                        return false;
                    SegmentMetadata.ComponentMetadata termsMeta = segment.componentMetadatas.getOptional(IndexComponentType.TERMS_DATA);
                    if (termsMeta != null && termsMeta.attributes != null
                        && "1".equals(termsMeta.attributes.get(V10SegmentMeta.ATTR_HAS_EXT_POSITIONS)))
                    {
                        return false;
                    }
                }
            }
            return true;
        }
        catch (IOException | RuntimeException e)
        {
            return false;
        }
    }

    @Override
    public int openFilesPerIndex(IndexContext indexContext)
    {
        if (indexContext.isVector())
            return super.openFilesPerIndex(indexContext);
        if (supportsBM25(indexContext))
            return indexContext.hasPositions() ? 5 : 4;
        return 3;
    }

    @Override
    public PrimaryKeyMap.Factory newPrimaryKeyMapFactory(IndexComponents.ForRead perSSTableComponents,
                                                         PrimaryKey.Factory primaryKeyFactory,
                                                         SSTableReader sstable)
    {
        Preconditions.checkArgument(primaryKeyFactory instanceof V9RowAwarePrimaryKeyFactory);
        V9RowAwarePrimaryKeyFactory rowAwareFactory = (V9RowAwarePrimaryKeyFactory) primaryKeyFactory;
        return rowAwareFactory.hasClustering ? new V10WidePrimaryKeyMap.Factory(perSSTableComponents, rowAwareFactory, sstable)
                                             : new V10SkinnyPrimaryKeyMap.Factory(perSSTableComponents, rowAwareFactory, sstable);
    }

    @Override
    public PerSSTableWriter newPerSSTableWriter(IndexDescriptor indexDescriptor) throws IOException
    {
        return new V10SSTableComponentsWriter(indexDescriptor.newPerSSTableComponentsForWrite());
    }

    @Override
    public Set<IndexComponentType> perSSTableComponentTypes(boolean hasClustering)
    {
        return hasClustering ? WIDE_PER_SSTABLE_COMPONENTS : SKINNY_PER_SSTABLE_COMPONENTS;
    }

    @Override
    public int openFilesPerSSTable(boolean hasClustering)
    {
        // all except GROUP_COMPLETION_MARKER, and GROUP_META and GROUP_PAGE_CHECKSUMS, which are read once
        return hasClustering ? WIDE_PER_SSTABLE_COMPONENTS.size() - 3 : SKINNY_PER_SSTABLE_COMPONENTS.size() - 3;
    }

    @Override
    public ByteOrder byteOrderFor(IndexComponentType indexComponentType, IndexContext context)
    {
        if (indexComponentType == IndexComponentType.PARTITION_TO_TOKEN || indexComponentType == IndexComponentType.PARTITION_TO_START_ROW
            || indexComponentType == IndexComponentType.GROUP_PAGE_CHECKSUMS)
            return ByteOrder.LITTLE_ENDIAN;
        if (context == null || !context.isVector())
        {
            if (indexComponentType == IndexComponentType.TERMS_DATA
                || indexComponentType == IndexComponentType.POSTING_LISTS
                || indexComponentType == IndexComponentType.POSTING_POSITIONS)
                return ByteOrder.BIG_ENDIAN;
            if (indexComponentType == IndexComponentType.PAGE_CHECKSUMS)
                return ByteOrder.LITTLE_ENDIAN;
        }
        return super.byteOrderFor(indexComponentType, context);
    }

    @Override
    public Map<IndexComponentType, FileHandle> openPerIndexFiles(IndexComponents.ForRead perIndexComponents,
                                                                 @Nullable MetadataSource metadataSource)
    {
        IndexContext context = perIndexComponents.context();
        if (context == null || context.isVector())
            return super.openPerIndexFiles(perIndexComponents, metadataSource);

        Map<IndexComponentType, FileHandle> files = new EnumMap<>(IndexComponentType.class);
        try
        {
            if (metadataSource == null)
                requireComponent(perIndexComponents, IndexComponentType.META);
            MetadataSource source = metadataSource != null ? metadataSource : MetadataSource.loadMetadata(perIndexComponents);
            V10IndexOutputs.FileLengths lengths = loadAndValidateLengths(perIndexComponents, source);
            long termsPages = lengths.termsLength >>> PageChecksums.PAGE_SHIFT;
            long postingsPages = lengths.postingsLength >>> PageChecksums.PAGE_SHIFT;
            long expectedChecksumsLen = lengths.checksumsLength();

            IndexComponent.ForRead checksumsComp = requireComponent(perIndexComponents, IndexComponentType.PAGE_CHECKSUMS);
            IndexComponent.ForRead termsComp = requireComponent(perIndexComponents, IndexComponentType.TERMS_DATA);
            IndexComponent.ForRead postingsComp = requireComponent(perIndexComponents, IndexComponentType.POSTING_LISTS);

            PageCheck selfCheck = PageChecksums.selfCheck(checksumsComp.file(), 0L, expectedChecksumsLen, null);
            FileHandle checksumsHandle = checksumsComp.createFileHandle(selfCheck);
            files.put(IndexComponentType.PAGE_CHECKSUMS, checksumsHandle);
            verifyFileLength(checksumsComp, checksumsHandle.dataLength(), expectedChecksumsLen);

            FileHandle termsHandle = createCheckedFileHandle(termsComp, checksumsHandle, null, 0L, lengths.termsLength);
            files.put(IndexComponentType.TERMS_DATA, termsHandle);
            verifyFileLength(termsComp, termsHandle.dataLength(), lengths.termsLength);

            FileHandle postingsHandle = createCheckedFileHandle(postingsComp, checksumsHandle, null, termsPages, lengths.postingsLength);
            files.put(IndexComponentType.POSTING_LISTS, postingsHandle);
            verifyFileLength(postingsComp, postingsHandle.dataLength(), lengths.postingsLength);

            if (lengths.positionsLength > 0L)
            {
                IndexComponent.ForRead positionsComp = requireComponent(perIndexComponents, IndexComponentType.POSTING_POSITIONS);
                FileHandle positionsHandle = createCheckedFileHandle(positionsComp, checksumsHandle, null,
                                                                     termsPages + postingsPages, lengths.positionsLength);
                files.put(IndexComponentType.POSTING_POSITIONS, positionsHandle);
                verifyFileLength(positionsComp, positionsHandle.dataLength(), lengths.positionsLength);
            }
            else if (perIndexComponents.has(IndexComponentType.POSTING_POSITIONS))
            {
                IndexComponent.ForRead unexpected = perIndexComponents.get(IndexComponentType.POSTING_POSITIONS);
                throw new CorruptIndexException("Unexpected POSTING_POSITIONS file when META records 0 bytes", unexpected.file().path());
            }

            if (supportsBM25(context))
            {
                IndexComponent.ForRead docLengthsComp = requireComponent(perIndexComponents, IndexComponentType.DOC_LENGTHS);
                // in memory, as they are few and a search would wait for them after the first page of lengths
                long firstPage = lengths.firstDocLengthsPage();
                PageChecksums.Loaded loaded = PageChecksums.Loaded.load(checksumsHandle, firstPage, PageChecksums.pageCount(lengths.docLengthsLength));
                PageCheck docLengthsCheck = new PageChecksums(docLengthsComp.file(), loaded, firstPage, lengths.docLengthsLength, null);
                files.put(IndexComponentType.DOC_LENGTHS, createFileHandle(docLengthsComp, docLengthsCheck, lengths.docLengthsLength));
            }
            return files;
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(files.values());
            if (t instanceof IOException)
                throw new UncheckedIOException((IOException) t);
            throw Throwables.unchecked(t);
        }
    }

    @Override
    public void validateIndexComponent(IndexComponent.ForRead component, boolean checksum)
    {
        if (component.isCompletionMarker())
            return;

        IndexComponentType type = component.componentType();
        if (type == IndexComponentType.GROUP_PAGE_CHECKSUMS || (checksum && V10KeyChecksums.isKeyFile(type) && component.parent().context() == null))
        {
            validateKeyPages(component, checksum);
            return;
        }

        IndexContext context = component.parent().context();
        if (context == null || context.isVector())
        {
            super.validateIndexComponent(component, checksum);
            return;
        }

        if (type != IndexComponentType.PAGE_CHECKSUMS
            && type != IndexComponentType.TERMS_DATA
            && type != IndexComponentType.POSTING_LISTS
            && type != IndexComponentType.POSTING_POSITIONS
            && type != IndexComponentType.DOC_LENGTHS)
        {
            super.validateIndexComponent(component, checksum);
            return;
        }

        IndexComponents.ForRead parent = component.parent();
        try
        {
            requireComponent(parent, IndexComponentType.META);
            MetadataSource source = MetadataSource.loadMetadata(parent);
            V10IndexOutputs.FileLengths lengths = loadAndValidateLengths(parent, source);
            long termsPages = lengths.termsLength >>> PageChecksums.PAGE_SHIFT;
            long postingsPages = lengths.postingsLength >>> PageChecksums.PAGE_SHIFT;
            long expectedChecksumsLen = lengths.checksumsLength();

            IndexComponent.ForRead checksumsComp = requireComponent(parent, IndexComponentType.PAGE_CHECKSUMS);
            PageCheck selfCheck = PageChecksums.selfCheck(checksumsComp.file(), 0L, expectedChecksumsLen, null);
            try (FileHandle checksumsHandle = checksumsComp.createFileHandle(selfCheck))
            {
                verifyFileLength(checksumsComp, checksumsHandle.dataLength(), expectedChecksumsLen);

                if (type == IndexComponentType.PAGE_CHECKSUMS)
                {
                    if (checksum)
                        scanAllPages(checksumsHandle);
                    return;
                }

                RebuffererFactory checksumReader = checksum ? checksumsHandle.rebuffererFactory().verifying()
                                                            : checksumsHandle.rebuffererFactory();
                long firstPage;
                long expectedLen;
                if (type == IndexComponentType.TERMS_DATA)
                {
                    firstPage = 0L;
                    expectedLen = lengths.termsLength;
                }
                else if (type == IndexComponentType.POSTING_LISTS)
                {
                    firstPage = termsPages;
                    expectedLen = lengths.postingsLength;
                }
                else if (type == IndexComponentType.DOC_LENGTHS)
                {
                    firstPage = lengths.firstDocLengthsPage();
                    expectedLen = lengths.docLengthsLength;
                }
                else
                {
                    firstPage = termsPages + postingsPages;
                    expectedLen = lengths.positionsLength;
                    if (expectedLen == 0L)
                        throw new CorruptIndexException("Unexpected POSTING_POSITIONS file when META records 0 bytes", component.file().path());
                }

                try (FileHandle handle = createCheckedFileHandle(component, checksumsHandle, checksumReader, firstPage, expectedLen))
                {
                    verifyFileLength(component, handle.dataLength(), expectedLen);
                    if (expectedLen > 0L)
                    {
                        validateHeader(handle, parent.version());
                        if (checksum)
                            scanAllPages(handle);
                    }
                }
            }
        }
        catch (Exception e)
        {
            throw validationFailure(component, checksum, e);
        }
    }

    private static void validateKeyPages(IndexComponent.ForRead component, boolean checksum)
    {
        IndexComponents.ForRead parent = component.parent();
        try
        {
            requireComponent(parent, IndexComponentType.GROUP_META);
            MetadataSource source = MetadataSource.loadMetadata(parent);
            boolean isKeyFile = component.componentType() != IndexComponentType.GROUP_PAGE_CHECKSUMS;
            try (FileHandle handle = isKeyFile ? V10KeyChecksums.load(parent, source).open(component.componentType())
                                               : V10KeyChecksums.openChecksums(parent, source))
            {
                if (isKeyFile)
                    validateHeader(handle, parent.version());
                if (checksum)
                    scanAllPages(handle);
            }
        }
        catch (Exception e)
        {
            throw validationFailure(component, checksum, e);
        }
    }

    private static RuntimeException validationFailure(IndexComponent.ForRead component, boolean checksum, Exception e)
    {
        logger.warn(component.parent().logMessage("{} failed for index component {} on SSTable {}"),
                    (checksum ? "Checksum validation" : "Validation"),
                    component,
                    component.parent().descriptor(),
                    e);
        if (e instanceof UncheckedIOException)
            return (UncheckedIOException) e;
        if (e instanceof IOException)
            return new UncheckedIOException((IOException) e);
        if (e.getCause() instanceof IOException)
            return new UncheckedIOException((IOException) e.getCause());
        return Throwables.unchecked(e);
    }

    /**
     * Opens a file that has to have the given length.
     */
    static FileHandle createFileHandle(IndexComponent.ForRead component, PageCheck pageCheck, long expectedLen) throws CorruptIndexException
    {
        FileHandle handle = component.createFileHandle(pageCheck);
        try
        {
            verifyFileLength(component, handle.dataLength(), expectedLen);
            return handle;
        }
        catch (Throwable t)
        {
            handle.close();
            throw t;
        }
    }

    private static FileHandle createCheckedFileHandle(IndexComponent.ForRead component,
                                                      FileHandle checksumsHandle,
                                                      @Nullable RebuffererFactory checksumReader,
                                                      long firstPage,
                                                      long expectedLen) throws IOException
    {
        FileHandle checksumsCopy = checksumsHandle.sharedCopy();
        PageChecksums pageCheck = null;
        try
        {
            pageCheck = checksumReader != null
                        ? new PageChecksums(component.file(), checksumsCopy, checksumReader, 0L, firstPage, expectedLen, null)
                        : new PageChecksums(component.file(), checksumsCopy, 0L, firstPage, expectedLen, null);
            return component.createFileHandle(pageCheck);
        }
        catch (Throwable t)
        {
            if (pageCheck != null)
                pageCheck.close();
            else
                checksumsCopy.close();
            throw t;
        }
    }

    public static String expectedComponentPath(IndexComponents components, IndexComponentType type)
    {
        String name = components.buildId().formatAsComponent(type, components.componentsContext());
        return components.descriptor().fileFor(new Component(SSTableFormat.Components.Types.CUSTOM, name)).path();
    }

    static IndexComponent.ForRead requireComponent(IndexComponents.ForRead components, IndexComponentType type) throws CorruptIndexException
    {
        IndexComponent.ForRead component = components.has(type) ? components.get(type) : null;
        if (component == null)
            throw new CorruptIndexException("Missing JA index component " + type, expectedComponentPath(components, type));
        return component;
    }

    private static V10IndexOutputs.FileLengths loadAndValidateLengths(IndexComponents.ForRead components, MetadataSource source) throws IOException
    {
        String metaPath = components.has(IndexComponentType.META)
                          ? components.get(IndexComponentType.META).file().path()
                          : expectedComponentPath(components, IndexComponentType.META);
        V10IndexOutputs.FileLengths lengths = V10IndexOutputs.readFileLengths(source, metaPath);
        if (lengths.termsLength <= 0L || (lengths.termsLength & PageChecksums.PAGE_MASK) != 0L)
        {
            throw new CorruptIndexException("Invalid JA TERMS_DATA length in META: " + lengths.termsLength, metaPath);
        }
        if (lengths.postingsLength < 0L || (lengths.postingsLength & PageChecksums.PAGE_MASK) != 0L)
        {
            throw new CorruptIndexException("Invalid JA POSTING_LISTS length in META: " + lengths.postingsLength, metaPath);
        }
        if (lengths.positionsLength < 0L || (lengths.positionsLength & PageChecksums.PAGE_MASK) != 0L)
        {
            throw new CorruptIndexException("Invalid JA POSTING_POSITIONS length in META: " + lengths.positionsLength, metaPath);
        }
        return lengths;
    }

    private static void verifyFileLength(IndexComponent.ForRead component, long actualLen, long expectedLen) throws CorruptIndexException
    {
        if (actualLen != expectedLen)
        {
            throw new CorruptIndexException("Invalid length for JA component " + component.componentType()
                                            + ": actual=" + actualLen + ", expected=" + expectedLen,
                                            component.file().path());
        }
    }

    private static void validateHeader(FileHandle handle, Version expectedVersion) throws IOException
    {
        try (IndexInput input = IndexFileUtils.instance().openInput(handle))
        {
            Version actual = SAICodecUtils.checkHeader(input, Version.JA);
            if (!actual.equals(expectedVersion))
                throw new CorruptIndexException("Unexpected header version " + actual + ", expected " + expectedVersion, handle.path());
        }
    }

    private static void scanAllPages(FileHandle handle)
    {
        long len = handle.dataLength();
        if (len == 0L)
            return;
        Rebufferer rebufferer = handle.rebuffererFactory().verifying().instantiateRebufferer(false);
        try
        {
            long pos = 0L;
            while (pos < len)
            {
                Rebufferer.BufferHolder holder = rebufferer.rebuffer(pos);
                try
                {
                    long end = holder.offset() + holder.buffer().limit();
                    if (end <= pos)
                    {
                        throw new CorruptSSTableException(
                            new CorruptIndexException("Unexpected EOF during page verification at " + pos, handle.path()),
                            handle.file());
                    }
                    pos = end;
                }
                finally
                {
                    holder.release();
                }
            }
        }
        finally
        {
            rebufferer.closeReader();
        }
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
        return new V10NumericIndexSearcher(sstableContext, indexFiles, segmentMetadata, indexContext);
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
        FileHandle postingsHandle = null;
        FileHandle positionsHandle = null;
        String expectedPositionsPath;
        try
        {
            postingsHandle = perIndexFiles.postingLists();
            positionsHandle = perIndexFiles.postingPositions();
            expectedPositionsPath = expectedComponentPath(perIndexComponents, IndexComponentType.POSTING_POSITIONS);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(termsHandle, postingsHandle, positionsHandle);
            throw t;
        }
        return new V10DictionaryReader(indexContext, termsHandle, postingsHandle, positionsHandle, termsMeta,
                                       expectedPositionsPath, encodingVersion);
    }
}
