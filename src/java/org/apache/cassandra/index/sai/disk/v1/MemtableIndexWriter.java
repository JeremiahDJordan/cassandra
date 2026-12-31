/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index.sai.disk.v1;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.BitSet;
import java.util.Collections;
import java.util.Map;
import java.util.NavigableSet;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

import com.google.common.base.Stopwatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.disk.MemtableTermsIterator;
import org.apache.cassandra.index.sai.disk.PerIndexWriter;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.kdtree.ImmutableOneDimPointValues;
import org.apache.cassandra.index.sai.disk.v1.kdtree.NumericIndexWriter;
import org.apache.cassandra.index.sai.disk.v1.trie.InvertedIndexWriter;
import org.apache.cassandra.index.sai.disk.v10.V10IndexOutputs;
import org.apache.cassandra.index.sai.disk.v10.V10LiteralIndexWriter;
import org.apache.cassandra.index.sai.disk.v10.V10NumericIndexWriter;
import org.apache.cassandra.index.sai.disk.v10.V10OnDiskFormat;
import org.apache.cassandra.index.sai.disk.v10.V10PresentRows;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.memory.CompactTextMemtableIndex;
import org.apache.cassandra.index.sai.memory.MemoryIndex;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.memory.RowMapping;
import org.apache.cassandra.index.sai.memory.TrieMemoryIndex;
import org.apache.cassandra.index.sai.memory.TrieMemtableIndex;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Column index writer that flushes indexed data directly from the corresponding Memtable index, without buffering index
 * data in memory.
 */
public class MemtableIndexWriter implements PerIndexWriter
{
    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    private final IndexComponents.ForWrite perIndexComponents;
    private final MemtableIndex memtableIndex;
    private final PrimaryKey.Factory pkFactory;
    private final RowMapping rowMapping;
    private final BooleanSupplier isIndexDropped;

    public MemtableIndexWriter(MemtableIndex memtableIndex,
                               IndexComponents.ForWrite perIndexComponents,
                               PrimaryKey.Factory pkFactory,
                               RowMapping rowMapping,
                               BooleanSupplier isIndexDropped)
    {
        assert rowMapping != null && rowMapping != RowMapping.DUMMY : "Row mapping must exist during FLUSH.";

        this.perIndexComponents = perIndexComponents;
        this.memtableIndex = memtableIndex;
        this.pkFactory = pkFactory;
        this.rowMapping = rowMapping;
        this.isIndexDropped = isIndexDropped;
    }

    @Override
    public IndexContext indexContext()
    {
        return perIndexComponents.context();
    }

    @Override
    public IndexComponents.ForWrite writtenComponents()
    {
        return perIndexComponents;
    }

    @Override
    public void addRow(PrimaryKey key, Row row, long sstableRowId)
    {
        // Memtable indexes are flushed directly to disk with the aid of a mapping between primary
        // keys and row IDs in the flushing SSTable. This writer, therefore, does nothing in
        // response to the flushing of individual rows.
    }

    @Override
    public void abort(Throwable cause)
    {
        // Without a cause, this is a normal abort of the SSTable write, not an error.
        String message = perIndexComponents.logMessage("Aborting index memtable flush for {}...");
        if (cause == null)
            logger.debug(message, perIndexComponents.descriptor());
        else
            logger.warn(message, perIndexComponents.descriptor(), cause);
        perIndexComponents.forceDeleteAllComponents();
    }

    @Override
    public void onSSTableWriterSwitched(Stopwatch stopwatch) throws IOException
    {
        // no-op for memtable index where all terms are already inside memory index, we can't get rid of memory index
        // until full flush are completed
    }

    @Override
    public void complete(Stopwatch stopwatch) throws IOException
    {
        long start = stopwatch.elapsed(TimeUnit.MILLISECONDS);

        // A dropped index isn't flushed, so that it leaves no components on the flushed SSTable; not on unload, when
        // the index must keep the flushed data.
        if (isIndexDropped.getAsBoolean())
        {
            logger.info(perIndexComponents.logMessage("Not flushing the dropped index to SSTable {}."), perIndexComponents.descriptor());
            return;
        }

        try
        {
            if (!rowMapping.hasRows() || (memtableIndex == null) || memtableIndex.isEmpty())
            {
                logger.debug(perIndexComponents.logMessage("No indexed rows to flush from SSTable {}."), perIndexComponents.descriptor());
                // Write a completion marker even though we haven't written anything to the index
                // so we won't try to build the index again for the SSTable
                perIndexComponents.markComplete();
                return;
            }

            final DecoratedKey minKey = rowMapping.minKey.partitionKey();
            final DecoratedKey maxKey = rowMapping.maxKey.partitionKey();

            if (indexContext().isVector())
            {
                flushVectorIndex(minKey, maxKey, start, stopwatch);
            }
            else if (memtableIndex instanceof CompactTextMemtableIndex)
            {
                CompactTextMemtableIndex compactIndex = (CompactTextMemtableIndex) memtableIndex;
                BitSet presentRows = V10PresentRows.builder(perIndexComponents);
                Int2IntHashMap docLengths = new Int2IntHashMap(Integer.MIN_VALUE);
                try (CompactTextMemtableIndex.CompactTermsIterator terms = compactIndex.prepareFlush(
                        rowMapping, presentRows, docLengths, perIndexComponents.byteComparableVersionFor(IndexComponentType.TERMS_DATA)))
                {
                    long cellCount = flush(minKey,
                                           maxKey,
                                           indexContext().getValidator(),
                                           terms,
                                           terms::getMinSSTableRowId,
                                           terms::getMaxSSTableRowId,
                                           rowMapping.maxSegmentRowId,
                                           presentRows,
                                           docLengths);
                    completeIndexFlush(cellCount, start, stopwatch);
                }
            }
            else
            {
                var iterator = rowMapping.merge(memtableIndex);
                BitSet presentRows = ((TrieMemtableIndex) memtableIndex).hasUnindexedValues() ? null : V10PresentRows.builder(perIndexComponents);
                try (MemtableTermsIterator terms = new MemtableTermsIterator(memtableIndex.getMinTerm(), memtableIndex.getMaxTerm(), iterator, presentRows))
                {
                    long cellCount = flush(minKey,
                                           maxKey,
                                           indexContext().getValidator(),
                                           terms,
                                           terms::getMinSSTableRowId,
                                           terms::getMaxSSTableRowId,
                                           rowMapping.maxSegmentRowId,
                                           presentRows,
                                           null);

                    completeIndexFlush(cellCount, start, stopwatch);
                }
            }
        }
        catch (Throwable t)
        {
            logger.error(perIndexComponents.logMessage("Error while flushing index {}"), t.getMessage(), t);
            indexContext().getIndexMetrics().ifPresent(m -> m.memtableIndexFlushErrors.inc());

            throw t;
        }
    }

    private long flush(DecoratedKey minKey,
                       DecoratedKey maxKey,
                       AbstractType<?> termComparator,
                       TermsIterator terms,
                       LongSupplier minSSTableRowId,
                       LongSupplier maxSSTableRowId,
                       int maxSegmentRowId,
                       @Nullable BitSet presentRows,
                       @Nullable Int2IntHashMap prebuiltDocLengths) throws IOException
    {
        long numPostings;
        long numRows;
        long totalTermCount;
        SegmentMetadataBuilder metadataBuilder = new SegmentMetadataBuilder(0, perIndexComponents);
        SegmentMetadata.ComponentMetadataMap indexMetas;
        boolean isJA = perIndexComponents.version().onOrAfter(Version.JA);
        V10IndexOutputs v10Outputs = isJA ? new V10IndexOutputs(perIndexComponents) : null;
        try
        {
            if (TypeUtil.isLiteral(termComparator))
            {
                boolean writeBM25 = isJA && V10OnDiskFormat.supportsBM25(indexContext());
                byte[] encodedDocLengths = null;
                int maxDocRowId = -1;
                Int2IntHashMap docLengths;
                BitSet truncatedRows = null;
                int truncatedPrefixBytes = 0;
                long termSum = 0L;
                long rowCount = 0L;
                if (prebuiltDocLengths != null)
                {
                    docLengths = prebuiltDocLengths;
                }
                else
                {
                    MemoryIndex[] rangeIndexes = ((TrieMemtableIndex) memtableIndex).getRangeIndexes();
                    boolean useDenseEncoded = writeBM25 && maxSegmentRowId >= 0 && maxSegmentRowId < V10PostingsWriter.MAX_DENSE_NORM_ROWS;
                    boolean needDocLengthsMap = !useDenseEncoded && (!isJA || writeBM25);
                    encodedDocLengths = useDenseEncoded ? new byte[maxSegmentRowId + 1] : null;
                    docLengths = needDocLengthsMap ? new Int2IntHashMap(Integer.MIN_VALUE) : null;
                    // Convert PrimaryKey->length map to rowId->length using RowMapping
                    for (int i = 0; i < rangeIndexes.length; i++)
                    {
                        TrieMemoryIndex trieMemoryIndex = (TrieMemoryIndex) rangeIndexes[i];
                        if (isJA && trieMemoryIndex.hasTruncatedTerms())
                        {
                            NavigableSet<PrimaryKey> truncKeys = trieMemoryIndex.truncatedKeys();
                            if (truncKeys != null)
                            {
                                for (PrimaryKey pk : truncKeys)
                                {
                                    int rowId = rowMapping.get(pk);
                                    if (rowId >= 0)
                                    {
                                        if (truncatedRows == null)
                                        {
                                            truncatedRows = new BitSet();
                                            truncatedPrefixBytes = trieMemoryIndex.literalPrefixBytes();
                                        }
                                        truncatedRows.set(rowId);
                                    }
                                }
                            }
                        }
                        for (Map.Entry<PrimaryKey, Integer> entry : trieMemoryIndex.getDocLengths().entrySet())
                        {
                            int rowId = rowMapping.get(entry.getKey());
                            if (rowId >= 0)
                            {
                                // a value that gives no terms has a length but no postings
                                if (presentRows != null)
                                    presentRows.set(rowId);
                                int len = entry.getValue().intValue();
                                if (encodedDocLengths != null)
                                {
                                    encodedDocLengths[rowId] = V10Bm25Impacts.encodeNorm(len);
                                    if (rowId > maxDocRowId)
                                        maxDocRowId = rowId;
                                    termSum += len;
                                    rowCount++;
                                }
                                else if (docLengths != null)
                                {
                                    docLengths.put(rowId, len);
                                }
                                else
                                {
                                    termSum += len;
                                    rowCount++;
                                }
                            }
                        }
                    }
                }

                if (isJA)
                {
                    CompressionParams compression = indexContext().getIndexWriterConfig().compressionFor(indexContext().getKeyspace(), true);
                    long expectedTerms = memtableIndex.getApproximateTermCount();
                    try (V10LiteralIndexWriter writer = new V10LiteralIndexWriter(v10Outputs, writeBM25, compression, expectedTerms))
                    {
                        writer.setPresentRows(presentRows);
                        writer.setTruncatedRows(truncatedRows, truncatedPrefixBytes);
                        if (encodedDocLengths != null)
                            indexMetas = writer.writeAll(metadataBuilder.intercept(terms), encodedDocLengths, maxDocRowId + 1);
                        else
                            indexMetas = writer.writeAll(metadataBuilder.intercept(terms), docLengths);
                        numPostings = writer.getPostingsCount();
                    }
                }
                else
                {
                    try (InvertedIndexWriter writer = new InvertedIndexWriter(perIndexComponents, writeFrequencies()))
                    {
                        indexMetas = writer.writeAll(metadataBuilder.intercept(terms), docLengths);
                        numPostings = writer.getPostingsCount();
                    }
                }

                if (docLengths != null)
                {
                    for (Int2IntHashMap.ValueIterator it = docLengths.values().iterator(); it.hasNext(); )
                        termSum += it.nextValue();
                    rowCount = docLengths.size();
                }
                totalTermCount = termSum;
                numRows = rowCount;
            }
            else if (isJA)
            {
                CompressionParams compression = indexContext().getIndexWriterConfig().compressionFor(indexContext().getKeyspace(), true);
                long expectedDistinct = indexContext().isNonFrozenCollection() ? -1L : rowMapping.size();
                try (V10NumericIndexWriter writer = new V10NumericIndexWriter(v10Outputs,
                                                                              TypeUtil.fixedSizeOf(termComparator),
                                                                              indexContext().getIndexWriterConfig(),
                                                                              compression,
                                                                              expectedDistinct))
                {
                    writer.setPresentRows(presentRows);
                    indexMetas = writer.writeAll(metadataBuilder.intercept(terms));
                    numPostings = writer.getPointCount();
                    // a line or polygon has several terms
                    numRows = TypeUtil.isLineOrPolygon(termComparator) ? countRows() : numPostings;
                    totalTermCount = numPostings;
                }
            }
            else
            {
                try (NumericIndexWriter writer = new NumericIndexWriter(perIndexComponents,
                                                                        TypeUtil.fixedSizeOf(termComparator),
                                                                        maxSegmentRowId,
                                                                        // The number of postings is unknown. Also, there are stale entries in IndexMemtable.
                                                                        Integer.MAX_VALUE,
                                                                        indexContext().getIndexWriterConfig()))
                {
                    ImmutableOneDimPointValues values = ImmutableOneDimPointValues.fromTermEnum(terms, termComparator);
                    indexMetas = writer.writeAll(metadataBuilder.intercept(values));
                    numPostings = writer.getPointCount();
                    numRows = numPostings;
                    totalTermCount = numPostings;
                }
            }

            // If no rows were written we need to delete any created column index components
            // so that the index is correctly identified as being empty (only having a completion marker)
            if (numPostings == 0)
            {
                if (v10Outputs != null)
                    v10Outputs.abort();
                perIndexComponents.forceDeleteAllComponents();
                return 0;
            }

            if (v10Outputs != null)
                v10Outputs.finish();

            if (perIndexComponents.version() == Version.JA
                && V10OnDiskFormat.supportsCount(indexContext())
                && memtableIndex instanceof TrieMemtableIndex
                && ((TrieMemtableIndex) memtableIndex).hasExactCount())
            {
                indexMetas.get(IndexComponentType.TERMS_DATA).attributes.put(V10OnDiskFormat.EXACT_COUNT, "1");
            }

            if (perIndexComponents.version() == Version.JA
                && !indexContext().isVector()
                && indexContext().getDefinition().isRegular()
                && !indexContext().isNonFrozenCollection()
                && (memtableIndex.getMemtable() instanceof TrieMemtable || !memtableIndex.hasCoveringDeletions()))
            {
                indexMetas.get(IndexComponentType.TERMS_DATA).attributes.put(V10OnDiskFormat.NO_SHADOWED_ROWS, "1");
            }

            long minRowId = presentRows != null ? presentRows.nextSetBit(0) : minSSTableRowId.getAsLong();
            long maxRowId = presentRows != null ? presentRows.length() - 1 : maxSSTableRowId.getAsLong();

            metadataBuilder.setNumRows(numRows);
            metadataBuilder.setTotalTermCount(totalTermCount);
            metadataBuilder.setKeyRange(pkFactory.createPartitionKeyOnly(minKey), pkFactory.createPartitionKeyOnly(maxKey));
            metadataBuilder.setRowIdRange(minRowId, maxRowId);
            metadataBuilder.setTermRange(terms.getMinTerm(), terms.getMaxTerm());
            metadataBuilder.setComponentsMetadata(indexMetas);
            SegmentMetadata metadata = metadataBuilder.build();

            try (MetadataWriter writer = new MetadataWriter(perIndexComponents))
            {
                SegmentMetadata.write(writer, Collections.singletonList(metadata));
                if (v10Outputs != null)
                    v10Outputs.writeMetadata(writer);
            }

            return numPostings;
        }
        catch (Throwable t)
        {
            if (v10Outputs != null)
                v10Outputs.abort();
            throw t;
        }
    }

    private long countRows()
    {
        long rows = 0;
        for (MemoryIndex rangeIndex : ((TrieMemtableIndex) memtableIndex).getRangeIndexes())
        {
            for (PrimaryKey key : ((TrieMemoryIndex) rangeIndex).getDocLengths().keySet())
            {
                if (rowMapping.get(key) >= 0)
                    rows++;
            }
        }
        return rows;
    }

    private boolean writeFrequencies()
    {
        // The components have the version of the memtable index, which the table's version can have changed from.
        return indexContext().isAnalyzed() && perIndexComponents.version().onOrAfter(Version.BM25_EARLIEST);
    }

    private void flushVectorIndex(DecoratedKey minKey, DecoratedKey maxKey, long startTime, Stopwatch stopwatch) throws IOException
    {
        var vectorIndex = (VectorMemtableIndex) memtableIndex;

        if (!vectorIndex.preFlush(rowMapping::get))
        {
            logger.debug(perIndexComponents.logMessage("Whole graph is deleted. Skipping index flush for {}."), perIndexComponents.descriptor());
            perIndexComponents.markComplete();
            return;
        }

        SegmentMetadata.ComponentMetadataMap metadataMap = vectorIndex.writeData(perIndexComponents);

        SegmentMetadata metadata = new SegmentMetadata(0,
                                                       rowMapping.size(), // TODO this isn't the right size metric.
                                                       0,
                                                       rowMapping.maxSegmentRowId,
                                                       pkFactory.createPartitionKeyOnly(minKey),
                                                       pkFactory.createPartitionKeyOnly(maxKey),
                                                       ByteBufferUtil.bytes(0), // VSTODO by pass min max terms for vectors
                                                       ByteBufferUtil.bytes(0), // VSTODO by pass min max terms for vectors
                                                       null,
                                                       metadataMap,
                                                       rowMapping.size(),
                                                       perIndexComponents.version());

        try (MetadataWriter writer = new MetadataWriter(perIndexComponents))
        {
            SegmentMetadata.write(writer, Collections.singletonList(metadata));
        }

        completeIndexFlush(rowMapping.size(), startTime, stopwatch);
    }

    private void completeIndexFlush(long cellCount, long startTime, Stopwatch stopwatch) throws IOException
    {
        perIndexComponents.markComplete();

        indexContext().getIndexMetrics().ifPresent(m -> m.memtableIndexFlushCount.inc());

        long elapsedTime = stopwatch.elapsed(TimeUnit.MILLISECONDS);

        logger.debug(perIndexComponents.logMessage("Completed flushing {} memtable index cells to SSTable {}. Duration: {} ms. Total elapsed: {} ms"),
                     cellCount,
                     perIndexComponents.descriptor(),
                     elapsedTime - startTime,
                     elapsedTime);

        indexContext().getIndexMetrics()
                .ifPresent(m -> m.memtableFlushCellsPerSecond.update((long) (cellCount * 1000.0 / Math.max(1, elapsedTime - startTime))));
    }
}
