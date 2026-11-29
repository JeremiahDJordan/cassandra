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

package org.apache.cassandra.index.sai;

import java.io.EOFException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import com.google.common.base.MoreObjects;
import com.google.common.collect.ImmutableSet;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.util.ByteBlockPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.guardrails.GuardrailViolatedException;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.guardrails.GuardrailsConfig;
import org.apache.cassandra.db.guardrails.MaxThreshold;
import org.apache.cassandra.db.lifecycle.ILifecycleTransaction;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.analyzer.ByteLimitedMaterializer;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.IndexWriterConfig;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.disk.vector.VectorValidation;
import org.apache.cassandra.index.sai.iterators.KeyRangeAntiJoinIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeUnionIterator;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.memory.MemtableKeyRangeIterator;
import org.apache.cassandra.index.sai.metrics.AbstractMetrics;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;
import org.apache.cassandra.index.sai.metrics.IndexMetrics;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.index.sai.view.IndexViewManager;
import org.apache.cassandra.index.sai.view.View;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MonotonicClock;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.concurrent.OpOrder;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_INDEX_METRICS_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_INDEX_READS_DISABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MAX_ANALYZED_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MAX_FROZEN_TERM_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MAX_STRING_TERM_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MAX_VECTOR_TERM_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR;
import static org.apache.cassandra.index.sai.plan.QueryController.INDEX_VERSION_DOES_NOT_SUPPORT_BM25;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Manage metadata for each column index.
 */
public class IndexContext
{
    private static final Logger logger = LoggerFactory.getLogger(IndexContext.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    // The values of the legacy cassandra.sai.max_*_size_kb system properties. A term size limit only uses them if the
    // property is set, or if the corresponding guardrail is disabled: see #maxTermSize().
    public static final int MAX_STRING_TERM_SIZE = SAI_MAX_STRING_TERM_SIZE.getInt() * 1024;
    public static final int MAX_FROZEN_TERM_SIZE = SAI_MAX_FROZEN_TERM_SIZE.getInt() * 1024;
    public static final int MAX_VECTOR_TERM_SIZE = SAI_MAX_VECTOR_TERM_SIZE.getInt() * 1024;
    public static final int MAX_ANALYZED_SIZE = SAI_MAX_ANALYZED_SIZE.getInt() * 1024;
    // The largest term RAMStringIndexer's BytesRefHash holds; larger ones would fail flushes and compactions.
    public static final long MAX_ON_DISK_TERM_SIZE = ByteBlockPool.BYTE_BLOCK_SIZE - 2;
    private static final String TERM_OVERSIZE_LOG_MESSAGE =
    "Can't add term of column {} to index for key: {}, term size {} max allowed size {}.";
    private static final String TERM_OVERSIZE_ERROR_MESSAGE =
    "Term of column %s exceeds the byte limit for index. Term size %s. Max allowed size %s.";

    public static final String ANALYZED_VALUE_NOT_INDEXED_WARNING =
    "The analyzed terms of the value of column %s reach the limit of cassandra.sai.max_analyzed_size_kb: the value " +
    "is written, but not indexed by %s.%s.";

    public static final String TERM_NOT_INDEXED_WARNING =
    "A term of the value of column %s is over the max term size: the value is written, but that term is not indexed " +
    "by %s.%s.";

    public static final String VECTOR_NOT_INDEXED_WARNING =
    "The vector of column %s is over the max term size: the value is written, but not indexed by %s.%s.";

    private static final String CANONICAL_SIZE_NOTE =
    "%s The size is that of the value in canonical form, which is what the index holds; the value is %d bytes as " +
    "written.";

    private static final String CANONICAL_SIZE_WARNING =
    "The size given for the value of column '%s' by the %s guardrail, %d bytes, is that of its canonical form, " +
    "which is what the index holds; the value is %d bytes as written.";

    private static final String MAP_ENTRY_OVERSIZE_LOG_MESSAGE =
    "Can't add an entry of map column {} to its ENTRIES index: {}.";
    private static final String MAP_ENTRY_OVERSIZE_ERROR_MESSAGE =
    "An entry of map column %s is too large for the ENTRIES index %s: %s.";

    private static final String ANALYZED_TERM_OVERSIZE_ERROR_MESSAGE =
    "Term's analyzed size for column %s exceeds the cumulative limit for index. Max allowed size %s.";

    public static final String MULTIPLE_HINTS_WITH_ORDER_BY_ERROR_MESSAGE =
    "Index hints including a SAI index used for ORDER BY cannot include any other index";

    private static final Set<AbstractType<?>> EQ_ONLY_TYPES =
            ImmutableSet.of(UTF8Type.instance, AsciiType.instance, BooleanType.instance, UUIDType.instance, BytesType.instance);

    public static final String ENABLE_SEGMENT_COMPACTION_OPTION_NAME = "enable_segment_compaction";

    private final AbstractType<?> partitionKeyType;
    private final ClusteringComparator clusteringComparator;

    private final String keyspace;
    private final String table;
    private final TableId tableId;
    private final ColumnMetadata column;
    private final IndexTarget.Type indexType;
    private final AbstractType<?> validator;
    private final ColumnFamilyStore cfs;

    // Config can be null if the column context is "fake" (i.e. created for a filtering expression).
    private final IndexMetadata config;
    private final VectorSimilarityFunction vectorSimilarityFunction;

    private final ConcurrentMap<Memtable, MemtableIndex> liveMemtables = new ConcurrentHashMap<>();

    private final IndexViewManager viewManager;
    @SuppressWarnings("OptionalUsedAsFieldOrParameterType")
    private final Optional<IndexMetrics> indexMetrics;
    private final ColumnQueryMetrics columnQueryMetrics;
    private final IndexWriterConfig indexWriterConfig;
    private final boolean isAnalyzed;
    private final boolean hasEuclideanSimilarityFunc;
    private final AbstractAnalyzer.AnalyzerFactory analyzerFactory;
    private final AbstractAnalyzer.AnalyzerFactory queryAnalyzerFactory;
    private final PrimaryKey.Factory primaryKeyFactory;

    private final Version version;

    // the term size guardrail of this index and the limits it falls back to, see #maxTermSize()
    private final MaxThreshold termSizeGuardrail;
    private final Function<GuardrailsConfig, DataStorageSpec.LongBytesBound> termSizeFailThreshold;
    private final long maxTermSizeOverride;
    private final long maxTermSizeWithoutGuardrail;

    private volatile boolean dropped = false;
    private volatile boolean usesApacheComponents = true;

    public IndexContext(@Nonnull String keyspace,
                        @Nonnull String table,
                        @Nonnull TableId tableId,
                        @Nonnull AbstractType<?> partitionKeyType,
                        @Nonnull ClusteringComparator clusteringComparator,
                        @Nonnull ColumnMetadata column,
                        @Nonnull IndexTarget.Type indexType,
                        IndexMetadata config,
                        @Nonnull ColumnFamilyStore cfs)
    {
        this.keyspace = keyspace;
        this.table = table;
        this.tableId = tableId;
        this.partitionKeyType = partitionKeyType;
        this.clusteringComparator = clusteringComparator;
        this.column = column;
        this.indexType = indexType;
        this.config = config;
        this.viewManager = new IndexViewManager(this);
        this.validator = TypeUtil.cellValueType(column, indexType);
        this.cfs = cfs;
        this.version = Version.current(keyspace);
        this.primaryKeyFactory = version.onDiskFormat().newPrimaryKeyFactory(clusteringComparator);

        String columnName = column.name.toString();

        if (config != null)
        {
            String fullIndexName = String.format("%s.%s.%s", this.keyspace, this.table, this.config.name);
            this.indexWriterConfig = IndexWriterConfig.fromOptions(fullIndexName, validator, config.options);
            this.isAnalyzed = AbstractAnalyzer.isAnalyzed(config.options);
            this.analyzerFactory = AbstractAnalyzer.fromOptions(columnName, validator, config.options);
            this.queryAnalyzerFactory = AbstractAnalyzer.hasQueryAnalyzer(config.options)
                                        ? AbstractAnalyzer.fromOptionsQueryAnalyzer(validator, config.options)
                                        : this.analyzerFactory;
            this.vectorSimilarityFunction = indexWriterConfig.getSimilarityFunction();
            this.hasEuclideanSimilarityFunc = vectorSimilarityFunction == VectorSimilarityFunction.EUCLIDEAN;

            this.indexMetrics = SAI_INDEX_METRICS_ENABLED.getBoolean() ? Optional.of(new IndexMetrics(this)) : Optional.empty();
            this.columnQueryMetrics = isVector() ? new ColumnQueryMetrics.VectorIndexMetrics(keyspace, table, getIndexName()) :
                                      isLiteral() ? new ColumnQueryMetrics.TrieIndexMetrics(keyspace, table, getIndexName())
                                                  : new ColumnQueryMetrics.BKDIndexMetrics(keyspace, table, getIndexName());

        }
        else
        {
            this.indexWriterConfig = IndexWriterConfig.emptyConfig();
            this.isAnalyzed = AbstractAnalyzer.isAnalyzed(Collections.emptyMap());
            this.analyzerFactory = AbstractAnalyzer.fromOptions(columnName, validator, Collections.EMPTY_MAP);
            this.queryAnalyzerFactory = this.analyzerFactory;
            this.vectorSimilarityFunction = null;
            this.hasEuclideanSimilarityFunc = false;

            // null config indicates a "fake" index context. As such, it won't actually be used for indexing/accessing
            // data, leaving these metrics unused. This also eliminates the overhead of creating these metrics on the
            // query path.
            this.indexMetrics = Optional.empty();
            this.columnQueryMetrics = null;
        }

        CassandraRelevantProperties maxTermSizeProperty;
        if (isVector())
        {
            this.termSizeGuardrail = Guardrails.saiVectorTermSize;
            this.termSizeFailThreshold = GuardrailsConfig::getSaiVectorTermSizeFailThreshold;
            maxTermSizeProperty = SAI_MAX_VECTOR_TERM_SIZE;
        }
        else if (isFrozen() && !isFrozenCollectionElements())
        {
            this.termSizeGuardrail = Guardrails.saiFrozenTermSize;
            this.termSizeFailThreshold = GuardrailsConfig::getSaiFrozenTermSizeFailThreshold;
            maxTermSizeProperty = SAI_MAX_FROZEN_TERM_SIZE;
        }
        else if (TypeUtil.isBytes(getValidator()))
        {
            // Blob terms have their own guardrail and share the legacy string property
            this.termSizeGuardrail = Guardrails.saiBlobTermSize;
            this.termSizeFailThreshold = GuardrailsConfig::getSaiBlobTermSizeFailThreshold;
            maxTermSizeProperty = SAI_MAX_STRING_TERM_SIZE;
        }
        else
        {
            this.termSizeGuardrail = Guardrails.saiStringTermSize;
            this.termSizeFailThreshold = GuardrailsConfig::getSaiStringTermSizeFailThreshold;
            maxTermSizeProperty = isAnalyzed ? SAI_MAX_ANALYZED_SIZE : SAI_MAX_STRING_TERM_SIZE;
        }
        this.maxTermSizeOverride = maxTermSizeOverride(maxTermSizeProperty);
        this.maxTermSizeWithoutGuardrail = maxTermSizeWithoutGuardrail(maxTermSizeProperty, isVector());


        logger.debug(logMessage("Initialized index context with index writer config: {}"), indexWriterConfig);
    }

    public Version version()
    {
        return version;
    }

    public AbstractType<?> keyValidator()
    {
        return partitionKeyType;
    }

    public PrimaryKey.Factory keyFactory()
    {
        return primaryKeyFactory;
    }

    public ClusteringComparator comparator()
    {
        return clusteringComparator;
    }

    public Optional<IndexMetrics> getIndexMetrics()
    {
        return indexMetrics;
    }

    public ColumnQueryMetrics getColumnQueryMetrics()
    {
        return columnQueryMetrics;
    }

    public String getKeyspace()
    {
        return keyspace;
    }
    public String getTable()
    {
        return table;
    }

    public TableId getTableId()
    {
        return tableId;
    }

    public ColumnFamilyStore columnFamilyStore()
    {
        return cfs;
    }

    public IPartitioner getPartitioner()
    {
        return cfs.getPartitioner();
    }

    public MemtableIndex initializeMemtableIndex(Memtable memtable)
    {
        return liveMemtables.computeIfAbsent(memtable, mt -> MemtableIndex.createIndex(this, mt));
    }

    /**
     * @param graphInserts where a vector index leaves its graph inserts for the caller, see
     *                     {@link CassandraOnHeapGraph#addAbsent(ByteBuffer, Object, CassandraOnHeapGraph.PendingInserts)}
     */
    public void index(DecoratedKey key, Row row, Memtable mt, OpOrder.Group opGroup, @Nullable CassandraOnHeapGraph.PendingInserts graphInserts)
    {
        MemtableIndex target = initializeMemtableIndex(mt);

        long start = nanoTime();

        // Use 0 for nowInSecs, as update() does for the old row, so that the index holds the values of all the cells of
        // the memtable that aren't tombstones, expired or not. A cell can be expired when it gets here: a hint, a
        // replayed or delayed write of a TTL'd value, or a TTL of a second when the second ticks. Skipping it would
        // leave the index without a value that a later update hands back as the old value: an update that writes the
        // same value again would see no change and leave the row unindexed, and one that removes the old value would
        // remove an occurrence that was never added. An expired value in the index only costs a candidate that
        // post-filtering rejects, the same as a value that expires after it was indexed.
        if (indexesVectorCells())
        {
            Cell<?> cell = vectorCell(row);
            if (cell != null)
                ((VectorMemtableIndex) target).update(key, row.clustering(), withoutOversizedVector(key, cell), mt, opGroup, graphInserts);
        }
        else if (indexesCollectionElements())
        {
            Iterator<ByteBuffer> bufferIterator = getValuesOf(key, row, 0);
            if (bufferIterator != null)
            {
                while (bufferIterator.hasNext())
                {
                    ByteBuffer value = bufferIterator.next();
                    target.index(key, row.clustering(), value, mt, opGroup, row);
                }
            }
        }
        else
        {
            ByteBuffer value = getValueOf(key, row, 0);
            ByteBuffer indexedValue = withoutOversizedVector(key, value);
            if (indexedValue == null && value != null && isLiveValue(row, value))
                warnNotIndexed(VECTOR_NOT_INDEXED_WARNING);
            target.index(key, row.clustering(), indexedValue, mt, opGroup, row);
        }
        indexMetrics.flatMap(metrics -> metrics.memtableIndexWriteLatency).ifPresent(timer ->
                timer.update(nanoTime() - start, TimeUnit.NANOSECONDS));
    }

    /**
     * The maximum size of a term of this index: the legacy cassandra.sai.max_*_size_kb system property of its kind if
     * set (the string one for blobs), else the failure threshold of its term size guardrail if enabled, else the
     * property's default. Except for vectors, it is at most {@link #MAX_ON_DISK_TERM_SIZE}.
     */
    public long maxTermSize()
    {
        long maxTermSize = maxTermSize(maxTermSizeOverride, termSizeFailThreshold, maxTermSizeWithoutGuardrail);
        return isVector() ? maxTermSize : Math.min(maxTermSize, MAX_ON_DISK_TERM_SIZE);
    }

    /** The size of a term as the sstable index writers hold it: map entries are byte-comparable encoded, larger. */
    private long onDiskTermSize(ByteBuffer term)
    {
        int size = term.remaining();
        if (!TypeUtil.isComposite(getValidator()) || size <= MAX_ON_DISK_TERM_SIZE / 2)
            return size;
        return ByteComparable.length(version.onDiskFormat().encodeForTrie(term, getValidator()),
                                     TypeUtil.byteComparableVersionForTermsData(version));
    }

    /** Whether the term is within {@link #maxTermSize()} and, unless a vector, what the sstable index writers hold. */
    private boolean fitsMaxTermSize(ByteBuffer term, long maxTermSize)
    {
        return term.remaining() <= maxTermSize && (isVector() || onDiskTermSize(term) <= MAX_ON_DISK_TERM_SIZE);
    }

    /**
     * The term this index holds for the given value: {@link TypeUtil#asIndexBytes}, or the value as written for a
     * literal whose canonical form doesn't fit {@link #maxTermSize()} or the sstable index writers while the value as
     * written does (queries search both forms, see {@link Expression#withUncanonicalizedBounds}).
     */
    public ByteBuffer asIndexTerm(ByteBuffer value)
    {
        ByteBuffer term = TypeUtil.asIndexBytes(value, getValidator());
        if (term == value || term == null || !isLiteral())
            return term;

        long maxTermSize = maxTermSize();
        return !fitsMaxTermSize(term, maxTermSize) && fitsMaxTermSize(value, maxTermSize) ? value : term;
    }

    /**
     * Returns the maximum size of the terms of a vector index, see {@link #maxTermSize()}.
     */
    public static long maxVectorTermSize()
    {
        return maxTermSize(maxTermSizeOverride(SAI_MAX_VECTOR_TERM_SIZE),
                           GuardrailsConfig::getSaiVectorTermSizeFailThreshold,
                           maxTermSizeWithoutGuardrail(SAI_MAX_VECTOR_TERM_SIZE, true));
    }

    private static long maxTermSize(long override,
                                    Function<GuardrailsConfig, DataStorageSpec.LongBytesBound> failThreshold,
                                    long withoutGuardrail)
    {
        if (override >= 0)
            return override;

        GuardrailsConfig config = Guardrails.CONFIG_PROVIDER.getOrCreate(null);
        DataStorageSpec.LongBytesBound threshold = config == null ? null : failThreshold.apply(config);
        if (threshold != null && threshold.toBytes() > 0)
            return threshold.toBytes();

        return withoutGuardrail;
    }

    private static long maxTermSizeOverride(CassandraRelevantProperties property)
    {
        return property.isPresent() ? property.getInt() * 1024L : -1;
    }

    private static long maxTermSizeWithoutGuardrail(CassandraRelevantProperties property, boolean isVector)
    {
        // Without a failure threshold, vectors are unbounded (their dimensions bound them), and strings and frozen
        // terms keep the default of the legacy property: the on-disk terms dictionary can't hold terms over 32KiB.
        return isVector ? Long.MAX_VALUE : Integer.parseInt(property.getDefaultValue()) * 1024L;
    }

    /**
     * Returns the given vector value, or {@code null} if it is over {@link #maxTermSize()}, so that the memtable index
     * leaves it out exactly as the sstable index writers do (see {@link #validateMaxTermSize(DecoratedKey, ByteBuffer)}).
     * Other values are returned as they are: the memtable index checks their (analyzed) terms itself.
     */
    @Nullable
    private ByteBuffer withoutOversizedVector(DecoratedKey key, @Nullable ByteBuffer value)
    {
        if (value == null || !isVector() || validateMaxTermSize(key, value))
            return value;
        return null;
    }

    // the cell of an oversized vector is indexed as the cell of no vector, see withoutOversizedVector(DecoratedKey, ByteBuffer);
    // the client is warned if the cell is live, as the memtable only passes the cells a write changed
    private Cell<?> withoutOversizedVector(DecoratedKey key, Cell<?> cell)
    {
        if (cell.isTombstone() || withoutOversizedVector(key, cell.buffer()) != null)
            return cell;
        if (cell.isLive(FBUtilities.nowInSeconds()))
            warnNotIndexed(VECTOR_NOT_INDEXED_WARNING);
        return cell.withUpdatedValue(ByteBufferUtil.EMPTY_BYTE_BUFFER);
    }

    /**
     * Applies the term size guardrail of this index to the terms of the given row written by a client mutation: warns
     * the client about terms over its warning threshold, and rejects the mutation if a term is over its failure
     * threshold, so that the write doesn't succeed without being fully indexed (CASSANDRA-19493). A term whose size is
     * checked in canonical form (see {@link #asSizeCheckedTerm}) and differs from the value's as written gets a note
     * saying so, in the rejection or in a client warning after the guardrail's.
     *
     * @throws GuardrailViolatedException if a term is over the failure threshold
     * @throws InvalidRequestException if a term is over the maximum term size while under the failure threshold
     */
    private void guardTermSizeForRow(DecoratedKey key, Row row, @Nullable ClientState state)
    {
        // Like any guardrail, these don't apply to superusers and internal writes, nor to the anonymous user when
        // authentication is disabled (whatever cassandra.enable_guardrails_for_anonymous_user says).
        if (state != null && (state.isSuper() || state.isSystem()))
            return;

        if (indexesCollectionElements())
        {
            Iterator<ByteBuffer> bufferIterator = getValuesOf(key, row, FBUtilities.nowInSeconds());
            while (bufferIterator != null && bufferIterator.hasNext())
                guardTermSizeForCell(bufferIterator.next(), state);
        }
        else
        {
            guardTermSizeForCell(getValueOf(key, row, FBUtilities.nowInSeconds()), state);
        }
    }

    /**
     * The value as the index holds it, for the term size checks of a client write: a literal in canonical form (see
     * {@link TypeUtil#asIndexBytes}), which can be larger than as written; other values as written.
     */
    private ByteBuffer asSizeCheckedTerm(ByteBuffer cellBuffer)
    {
        return isLiteral() ? TypeUtil.asIndexBytes(cellBuffer, getValidator()) : cellBuffer;
    }

    private void guardTermSizeForCell(@Nullable ByteBuffer cellBuffer, @Nullable ClientState state)
    {
        if (cellBuffer == null || cellBuffer.remaining() == 0)
            return;

        ByteBuffer term = asSizeCheckedTerm(cellBuffer);
        if (term.remaining() == cellBuffer.remaining())
        {
            guardTermSize(term, state);
            return;
        }

        try
        {
            guardTermSize(term, state);
        }
        catch (InvalidRequestException e)
        {
            throw withCanonicalSizeNote(e, cellBuffer);
        }

        // the guardrail's warning gives the size of the term: say so in a warning of its own, which an application
        // may log on its own line
        if (termSizeGuardrail.warnsOn(term.remaining(), state))
            ClientWarn.instance.warn(String.format(CANONICAL_SIZE_WARNING, getColumnName(), termSizeGuardrail.name,
                                                   term.remaining(), cellBuffer.remaining()));
    }

    /**
     * The given rejection of a value whose term is checked in canonical form (see {@link #asSizeCheckedTerm}), with a
     * note saying that the size it gives is that form's, which differs from the value's as written, and the given
     * rejection as its cause. A guardrail's rejection stays a {@link GuardrailViolatedException}.
     */
    private static InvalidRequestException withCanonicalSizeNote(InvalidRequestException e, ByteBuffer value)
    {
        String message = String.format(CANONICAL_SIZE_NOTE, e.getMessage(), value.remaining());
        return e instanceof GuardrailViolatedException
               ? ((GuardrailViolatedException) e).withMessage(message)
               : new InvalidRequestException(message, e);
    }

    private void guardTermSize(ByteBuffer cellBuffer, @Nullable ClientState state)
    {
        // Only literal and vector terms have a max term size: the others are indexed with a fixed size (see
        // TypeUtil#asIndexBytes), whatever the size of the value, so only the guardrail applies to them.
        long maxTermSize = maxTermSize();
        boolean hasMaxTermSize = (isLiteral() || isVector()) && (state == null || state.isOrdinaryUser());
        if (isAnalyzed)
        {
            // An analyzer can make a term larger than the value, so its terms are checked unless it bounds them by the
            // size of the value under every limit below. Analyzers with a bound only take text, whose on-disk size is
            // its size.
            long maxTermsBound = analyzerFactory.maxTermsSize(cellBuffer.remaining());
            long maxTermBound = analyzerFactory.maxTermSize(cellBuffer.remaining());
            if (maxTermsBound >= 0 && maxTermsBound < MAX_ANALYZED_SIZE
                && (!hasMaxTermSize || maxTermBound <= maxTermSize)
                && !termSizeGuardrail.triggersOn(maxTermBound, state))
                return;
        }
        else
        {
            boolean overMaxTermSize = hasMaxTermSize && !fitsMaxTermSize(cellBuffer, maxTermSize);
            if (!overMaxTermSize && !termSizeGuardrail.triggersOn(cellBuffer.remaining(), state))
                return;
        }

        AbstractAnalyzer analyzer = getAnalyzerFactory().create();
        analyzer.reset(cellBuffer.duplicate());
        try
        {
            int termCount = 0;
            long termsSize = 0;
            while (analyzer.hasNext())
            {
                ByteBuffer term = analyzer.next();
                int size = term.remaining();
                termCount++;
                termsSize += size;

                // A term under the failure threshold may still be over the max term size, if a legacy system property
                // lowers it, if the guardrail is disabled, or if it's more than the sstable index writers can hold:
                // reject it too, rather than not index it. The term may be larger than the value (lower-casing or
                // normalizing can add bytes), so this doesn't depend on the size of the value.
                if (hasMaxTermSize && !fitsMaxTermSize(term, maxTermSize) && !termSizeGuardrail.failsOn(size, state))
                    throw new InvalidRequestException(
                        String.format(TERM_OVERSIZE_ERROR_MESSAGE,
                                      column.name,
                                      FBUtilities.prettyPrintMemory(Math.max(size, onDiskTermSize(term))),
                                      FBUtilities.prettyPrintMemory(maxTermSize)));

                termSizeGuardrail.guard(size, getColumnName(), false, state);
            }

            // A value whose analyzed terms add up to the max analyzed size is accepted, but not indexed (see
            // ByteLimitedMaterializer): tell the client, since we've analyzed the value anyway.
            if (ByteLimitedMaterializer.exceedsMaxAnalyzedSize(termCount, termsSize))
                warnNotIndexed(ANALYZED_VALUE_NOT_INDEXED_WARNING);
        }
        finally
        {
            analyzer.end();
        }
    }

    /**
     * Whether the given value of the row, which the memtable index gets whether it's live or not (see
     * {@link #index(DecoratedKey, Row, Memtable, OpOrder.Group, CassandraOnHeapGraph.PendingInserts)}), is live now:
     * the value of a primary key column is in every row of the key, so it's live if the row has live data.
     */
    public boolean isLiveValue(Row row, ByteBuffer value)
    {
        long nowInSec = FBUtilities.nowInSeconds();
        if (column.isPrimaryKeyColumn())
            return row.hasLiveData(nowInSec, cfs.metadata().enforceStrictLiveness());

        if (isNonFrozenCollection())
        {
            ComplexColumnData cells = row.getComplexColumnData(column);
            if (cells == null)
                return false;
            for (Cell<?> cell : cells)
            {
                // as TypeUtil#collectionIterator, which leaves out the map entries that are too large for the index
                if (cell.isLive(nowInSec)
                    && (indexType != IndexTarget.Type.KEYS_AND_VALUES || TypeUtil.fitsMapEntryTerm(cell))
                    && value.equals(TypeUtil.cellValue(column, indexType, cell)))
                    return true;
            }
            return false;
        }

        Cell<?> cell = row.getCell(column);
        return cell != null && cell.isLive(nowInSec);
    }

    /**
     * Warns the client that a value isn't (fully) indexed, with the given format of the column, keyspace and index
     * names. The warning is keyed by its text, which is the same on the coordinator and on the replicas, so that they
     * warn once.
     */
    public void warnNotIndexed(String format)
    {
        String warning = String.format(format, getColumnName(), keyspace, getIndexName());
        ClientWarn.instance.warn(warning, warning);
    }

    /**
     * Validates the size of the terms of the given row against {@link #maxTermSize()}, and throws an exception if one
     * of them is over it (and, for an analyzed index, if their cumulative size is over it). This is the legacy
     * coordinator validation, used instead of the guardrail if {@code cassandra.sai.validate_max_term_size_at_coordinator}
     * is {@code true}.
     */
    public void validateMaxTermSizeForRow(DecoratedKey key, Row row)
    {
        AbstractAnalyzer analyzer = getAnalyzerFactory().create();
        if (indexesCollectionElements())
        {
            Iterator<ByteBuffer> bufferIterator = getValuesOf(key, row, FBUtilities.nowInSeconds());
            while (bufferIterator != null && bufferIterator.hasNext())
                validateMaxTermSizeForCell(analyzer, key, bufferIterator.next());
        }
        else
        {
            ByteBuffer value = getValueOf(key, row, FBUtilities.nowInSeconds());
            validateMaxTermSizeForCell(analyzer, key, value);
        }
    }

    private void validateMaxTermSizeForCell(AbstractAnalyzer analyzer, DecoratedKey key, @Nullable ByteBuffer cellBuffer)
    {
        if (cellBuffer == null || cellBuffer.remaining() == 0)
            return;

        ByteBuffer term = asSizeCheckedTerm(cellBuffer);
        if (term.remaining() == cellBuffer.remaining())
        {
            validateTermSizes(analyzer, key, term);
            return;
        }

        try
        {
            validateTermSizes(analyzer, key, term);
        }
        catch (InvalidRequestException e)
        {
            throw withCanonicalSizeNote(e, cellBuffer);
        }
    }

    private void validateTermSizes(AbstractAnalyzer analyzer, DecoratedKey key, ByteBuffer cellBuffer)
    {
        analyzer.reset(cellBuffer);
        try
        {
            // the same limits as when indexing (see ByteLimitedMaterializer#materializeTokens and
            // SegmentBuilder#analyzeAndAdd): each term is bounded by the max term size, several by the max analyzed size
            int tokenCount = 0;
            long bytesCount = 0;
            while (analyzer.hasNext())
            {
                ByteBuffer term = analyzer.next();
                int size = term.remaining();
                if (!validateMaxTermSize(key, term))
                {
                    String error = String.format(TERM_OVERSIZE_ERROR_MESSAGE,
                                                 column.name,
                                                 FBUtilities.prettyPrintMemory(Math.max(size, onDiskTermSize(term))),
                                                 FBUtilities.prettyPrintMemory(maxTermSize()));
                    throw new InvalidRequestException(error);
                }

                tokenCount++;
                bytesCount += size;
                if (ByteLimitedMaterializer.exceedsMaxAnalyzedSize(tokenCount, bytesCount))
                {
                    String error = String.format(ANALYZED_TERM_OVERSIZE_ERROR_MESSAGE,
                                                 column.name, FBUtilities.prettyPrintMemory(MAX_ANALYZED_SIZE));
                    throw new InvalidRequestException(error);
                }
            }
        }
        finally
        {
            analyzer.end();
        }
    }


    /**
     * Validates the size of a term being indexed against {@link #maxTermSize()}, logging oversized terms.
     * @return true if given term is valid and can be indexed; otherwise false.
     */
    public boolean validateMaxTermSize(DecoratedKey key, ByteBuffer term)
    {
        long maxTermSize = maxTermSize();
        if (!fitsMaxTermSize(term, maxTermSize))
        {
            noSpamLogger.warn(logMessage(TERM_OVERSIZE_LOG_MESSAGE),
                              getColumnName(),
                              keyValidator().getString(key.getKey()),
                              FBUtilities.prettyPrintMemory(Math.max(term.remaining(),
                                                                     isVector() ? 0 : onDiskTermSize(term))),
                              FBUtilities.prettyPrintMemory(maxTermSize));
            return false;
        }

        return true;
    }

    /**
     * @param graphInserts where a vector index leaves its graph inserts for the caller, see
     *                     {@link CassandraOnHeapGraph#addAbsent(ByteBuffer, Object, CassandraOnHeapGraph.PendingInserts)}
     */
    public void update(DecoratedKey key, Row oldRow, Row newRow, Memtable memtable, OpOrder.Group opGroup, @Nullable CassandraOnHeapGraph.PendingInserts graphInserts)
    {
        if (version.equals(Version.AA))
        {
            // AA cannot handle updates because it indexes partition keys instead of fully qualified primary keys.
            index(key, newRow, memtable, opGroup, graphInserts);
            return;
        }

        MemtableIndex target = liveMemtables.get(memtable);
        if (target == null)
            return;

        if (indexesVectorCells())
        {
            // The rows passed here only hold the cells the write changed, so the vector index gets the cell of every
            // write and reconciles it itself, see VectorMemtableIndex#update(..., Cell, ...).
            Cell<?> cell = vectorCell(newRow);
            if (cell != null)
                ((VectorMemtableIndex) target).update(key, newRow.clustering(), withoutOversizedVector(key, cell), memtable, opGroup, graphInserts);
            return;
        }

        // Use 0 for nowInSecs to get the value(s) from the oldRow regardless of its liveness status. To get to this point,
        // C* has already determined this is the current represntation of the oldRow in the memtable, and that means
        // we need to add the newValue to the index and remove the oldValue from it, even if it has already expired via
        // TTL. The new values are read the same way, for the reason given in index().
        if (indexesCollectionElements())
        {
            Iterator<ByteBuffer> oldValues = getValuesOf(key, oldRow, 0);
            Iterator<ByteBuffer> newValues = getValuesOf(key, newRow, 0);
            target.update(key, oldRow.clustering(), oldValues, newValues, memtable, opGroup, newRow);
        }
        else
        {
            ByteBuffer oldValue = getValueOf(key, oldRow, 0);
            ByteBuffer newValue = withoutOversizedVector(key, getValueOf(key, newRow, 0));
            target.update(key, oldRow.clustering(), oldValue, newValue, memtable, opGroup, newRow);
        }
    }

    private boolean indexesVectorCells()
    {
        return isVector()
               && !indexesCollectionElements()
               && (column.kind == ColumnMetadata.Kind.REGULAR || column.kind == ColumnMetadata.Kind.STATIC);
    }

    // the vector cell of the row or, if it has none, a tombstone for its row deletion, which may shadow the vector
    private Cell<?> vectorCell(Row row)
    {
        // the cell of a static column is only in the static row, and a row deletion doesn't delete it
        if (column.isStatic() != row.isStatic())
            return null;

        Cell<?> cell = row.getCell(column);
        if (cell != null || row.deletion().isLive())
            return cell;

        DeletionTime deletion = row.deletion().time();
        return BufferCell.tombstone(column, deletion.markedForDeleteAt(), deletion.localDeletionTime());
    }

    /**
     * Removes the value(s) that the memtable no longer holds for a row: data that an update removed and replaced with
     * nothing (see {@link org.apache.cassandra.index.Index.Indexer#removeRowData}). The row may still exist. Unlike an
     * update, this doesn't count as a write of the memtable index.
     */
    public void removeRowData(DecoratedKey key, Row oldRow, Memtable memtable, OpOrder.Group opGroup)
    {
        // AA indexes partition keys, so it can't remove the value of a single row (as for updates)
        if (version.equals(Version.AA))
            return;

        // The removed data says nothing about the row's key: the row may keep other cells (a deletion older than some
        // of them, or a collection deletion), and the value of a primary key column never changes for a key, so an
        // entry left behind for a removed row is only a candidate that reading the row rejects.
        if (column.isPrimaryKeyColumn())
            return;

        MemtableIndex target = liveMemtables.get(memtable);
        if (target == null)
            return;

        // Use 0 for nowInSecs to get the value(s) of the removed row regardless of their liveness, as update() does
        if (indexesCollectionElements())
        {
            Iterator<ByteBuffer> oldValues = getValuesOf(key, oldRow, 0);
            if (oldValues != null)
                target.remove(key, oldRow.clustering(), oldValues, memtable, opGroup);
        }
        else
        {
            ByteBuffer oldValue = getValueOf(key, oldRow, 0);
            if (oldValue != null)
                target.remove(key, oldRow.clustering(), oldValue, memtable, opGroup);
        }
    }

    public void renewMemtable(Memtable renewed)
    {
        // remove every index but the one that corresponds to the post-truncate Memtable
        liveMemtables.keySet().removeIf(m -> m != renewed);
    }

    public void discardMemtable(Memtable discarded)
    {
        liveMemtables.remove(discarded);
    }

    public MemtableIndex getPendingMemtableIndex(ILifecycleTransaction txn)
    {
        return liveMemtables.keySet().stream()
                            .filter(m -> txn.equals(m.getFlushTransaction()))
                            .findFirst()
                            .map(liveMemtables::get)
                            .orElse(null);
    }

    // Returns an iterator for NEQ, NOT_CONTAINS_KEY, NOT_CONTAINS_VALUE, which
    // 1. Either includes everything if the column type values can be truncated and
    // thus the keys cannot be matched precisely,
    // 2. or includes everything minus the keys matching the expression
    // if the column type values cannot be truncated, i.e., matching the keys is always precise.
    // (not matching precisely will lead to false negatives)
    // 3. or includes everything if the expression's value is an empty value that the index doesn't store, which
    // matches no indexed value (see Expression#hasUnindexedEmptyValue).
    // The negations on a collection index (NOT CONTAINS, NOT CONTAINS KEY and m[k] != v) include everything, because
    // the index can match keys whose collection no longer holds the value (see IndexContext#canSubtractMatches).
    //
    // keys k such that row(k) not contains v = (all keys) \ (keys k such that row(k) contains v)
    //
    // For an index on a static column, all keys are the keys of the static rows of all partitions, which match the
    // whole partitions, including those with only a static row and those without one.
    //
    // Note that rows in other indexes are not matched, so this can return false positives,
    // but they are not a problem as post-filtering would get rid of them.
    // The keys matched in other indexes cannot be safely subtracted
    // as indexes may contain false positives caused by deletes and updates.
    private KeyRangeIterator getNonEqIterator(QueryContext context, Collection<MemtableIndex> memtables, Expression expression, AbstractBounds<PartitionPosition> keyRange, boolean subtractMatches)
    {
        KeyRangeIterator allKeys = scanMemtable(keyRange, memtables);
        if (!subtractMatches
            || TypeUtil.supportsRounding(expression.validator)
            || !version.onDiskFormat().indexFeatureSet().isRowAware()
            || !canSubtractMatches(expression)
            || expression.hasUnindexedEmptyValue())
        {
            return allKeys;
        }
        else
        {
            Expression negExpression = expression.negated();
            KeyRangeIterator matchedKeys = searchMemtable(context, memtables, negExpression, keyRange);
            return KeyRangeAntiJoinIterator.create(allKeys, matchedKeys);
        }
    }

    /**
     * Whether the rows an index matches with the negation of a non-equality expression can be subtracted from all its
     * rows. Not for collection element, key and entry indexes: their entries can be stale (expired by a TTL, shadowed
     * by a deletion in another SSTable, or overwritten elements the memtable index wasn't given) until compaction.
     */
    public static boolean canSubtractMatches(Expression expression)
    {
        return !expression.context.indexesCollectionElements();
    }

    public KeyRangeIterator searchMemtable(QueryContext context, Collection<MemtableIndex> memtables, Expression expression, AbstractBounds<PartitionPosition> keyRange)
    {
        return searchMemtable(context, memtables, expression, keyRange, true);
    }

    /**
     * @param subtractMatches see {@link SSTableIndex#search(Expression, AbstractBounds, QueryContext, boolean, boolean)}
     */
    public KeyRangeIterator searchMemtable(QueryContext context, Collection<MemtableIndex> memtables, Expression expression, AbstractBounds<PartitionPosition> keyRange, boolean subtractMatches)
    {
        if (expression.getOp().isNonEquality())
        {
            return getNonEqIterator(context, memtables, expression, keyRange, subtractMatches);
        }

        if (memtables.isEmpty())
        {
            return KeyRangeIterator.empty();
        }

        KeyRangeUnionIterator.Builder builder = KeyRangeUnionIterator.builder();

        try
        {
            for (MemtableIndex index : memtables)
                builder.add(index.search(context, expression, keyRange));

            return builder.build();
        }
        catch (Exception ex)
        {
            FileUtils.closeQuietly(builder.ranges());
            throw ex;
        }
    }

    private KeyRangeIterator scanMemtable(AbstractBounds<PartitionPosition> keyRange, Collection<MemtableIndex> memtables)
    {
        if (memtables.isEmpty())
        {
            return KeyRangeIterator.empty();
        }

        KeyRangeIterator.Builder builder = KeyRangeUnionIterator.builder(memtables.size());

        try
        {
            for (MemtableIndex memtableIndex : memtables)
            {
                Memtable memtable = memtableIndex.getMemtable();
                KeyRangeIterator memtableIterator = new MemtableKeyRangeIterator(memtable, primaryKeyFactory, keyRange, getDefinition().isStatic());
                builder.add(memtableIterator);
            }

            return builder.build();
        }
        catch (Exception ex)
        {
            FileUtils.closeQuietly(builder.ranges());
            throw ex;
        }
    }


    public long liveMemtableWriteCount()
    {
        return liveMemtables.values().stream().mapToLong(MemtableIndex::writeCount).sum();
    }

    public long estimatedOnHeapMemIndexMemoryUsed()
    {
        return liveMemtables.values().stream().mapToLong(MemtableIndex::estimatedOnHeapMemoryUsed).sum();
    }

    public long estimatedOffHeapMemIndexMemoryUsed()
    {
        return liveMemtables.values().stream().mapToLong(MemtableIndex::estimatedOffHeapMemoryUsed).sum();
    }

    /**
     * @return A set of SSTables which have attached to them invalid index components.
     */
    public Set<SSTableContext> onSSTableChanged(Collection<SSTableReader> oldSSTables,
                                                Collection<SSTableContext> newContexts,
                                                boolean validate)
    {
        return viewManager.update(oldSSTables, newContexts, validate);
    }

    public ColumnMetadata getDefinition()
    {
        return column;
    }

    public AbstractType<?> getValidator()
    {
        return validator;
    }

    public IndexTarget.Type getIndexTargetType()
    {
        return indexType;
    }

    public boolean isNonFrozenCollection()
    {
        return TypeUtil.isNonFrozenCollection(column.type);
    }

    public boolean isCollection()
    {
        return column.type.isCollection();
    }

    public boolean isFrozen()
    {
        return TypeUtil.isFrozen(column.type);
    }

    public String getColumnName()
    {
        return column.name.toString();
    }

    public String getIndexName()
    {
        return this.config == null ? null : config.name;
    }

    @Nullable
    public IndexMetadata getIndexMetadata()
    {
        return config;
    }

    public int getIntOption(String name, int defaultValue)
    {
        String value = this.config.options.get(name);
        if (value == null)
            return defaultValue;

        try
        {
            return Integer.parseInt(value);
        }
        catch (NumberFormatException e)
        {
            logger.error("Failed to parse index configuration " + name + " = " + value + " as integer");
            return defaultValue;
        }
    }

    public AbstractAnalyzer.AnalyzerFactory getAnalyzerFactory()
    {
        return analyzerFactory;
    }

    public AbstractAnalyzer.AnalyzerFactory getQueryAnalyzerFactory()
    {
        return queryAnalyzerFactory;
    }

    public IndexWriterConfig getIndexWriterConfig()
    {
        return indexWriterConfig;
    }

    public View getView()
    {
        return viewManager.getView();
    }

    public View getReferencedView(long timeoutNanos)
    {
        long deadline = MonotonicClock.Global.approxTime.now() + timeoutNanos;
        do
        {
            View view = viewManager.getView();
            if (view.reference())
                return view;
        } while (!MonotonicClock.Global.approxTime.isAfter(deadline));

        return null;
    }

    /**
     * @return total number of per-index open files
     */
    public int openPerIndexFiles()
    {
        return viewManager.getView().size() * version.onDiskFormat().openFilesPerIndex(this);
    }

    public void prepareSSTablesForRebuild(Collection<SSTableReader> sstablesToRebuild)
    {
        viewManager.prepareSSTablesForRebuild(sstablesToRebuild);
    }

    public boolean isIndexed()
    {
        return config != null && !dropped;
    }

    public boolean isDropped()
    {
        return dropped;
    }

    /**
     * @return whether this index uses the components that Apache Cassandra wrote for an index of its name on an
     * SSTable (see {@link IndexDescriptor}): not before the initial build of an index added to an existing table is
     * over, as those components may belong to a dropped index of the same name; the initial build replaces them.
     */
    public boolean usesApacheComponents()
    {
        return usesApacheComponents;
    }

    public void setUsesApacheComponents(boolean usesApacheComponents)
    {
        this.usesApacheComponents = usesApacheComponents;
    }

    /**
     * @return whether the column is analyzed, meaning it uses an analyzer that isn't no-op.
     */
    public boolean isAnalyzed()
    {
        return isAnalyzed;
    }

    /**
     * Called when index is dropped. Mark all {@link SSTableIndex} as released and per-column index files
     * will be removed when in-flight queries completed and {@code obsolete} is true.
     *
     * @param obsolete true if index files should be deleted after invalidate; false otherwise.
     */
    public void invalidate(boolean obsolete)
    {
        dropped = true;
        liveMemtables.clear();
        viewManager.invalidate(obsolete);
        indexMetrics.ifPresent(AbstractMetrics::release);
        if (columnQueryMetrics != null)
            columnQueryMetrics.release();

        analyzerFactory.close();
        if (queryAnalyzerFactory != analyzerFactory)
        {
            queryAnalyzerFactory.close();
        }
    }

    public ConcurrentMap<Memtable, MemtableIndex> getLiveMemtables()
    {
        return liveMemtables;
    }

    public SSTableContext getSSTableContext(SSTableReader sstable)
    {
        // This method is only used in tests, returning null for now
        return null;
    }

    /**
     * Returns whether this index supports the CQL {@code LIKE} restrictions: prefix ({@code LIKE '<term>%'}),
     * suffix, contains and generic patterns.
     * <p>
     * These are supported on non-tokenized indexes of plain {@code text}/{@code ascii} columns: the terms
     * dictionary then contains whole (though possibly normalized, e.g. lowercased) terms in sorted order, so
     * prefixes map to contiguous scans of it and the other patterns to automaton intersections with it.
     * Tokenizing (Lucene) analyzers break the 1:1 mapping between column values and indexed terms, making
     * pattern semantics over the indexed terms undefined.
     * <p>
     * Collections are not supported, frozen (the term is the whole serialized collection) or not: {@code LIKE}
     * is a restriction on the value of a column, and CQL defines no element-wise semantics for it, as it does for
     * {@code CONTAINS}/{@code CONTAINS KEY} (which {@code LIKE_KEY}/{@code LIKE_VALUE} operators and the
     * corresponding post-filtering would have to introduce). The terms of the keys/values/entries indexes of
     * non-frozen collections could serve such a feature (the entries index excepted: its terms are composites).
     * <p>
     * Reversed (DESC clustering) string columns are supported: their terms are the raw, un-reversed value bytes.
     */
    public boolean supportsLikeQueries()
    {
        // a string type: the validators of frozen collections and of map entries are not
        return TypeUtil.isUTF8OrAscii(validator)
               // not the keys or values of a collection, whose validator is the element type
               && !indexesCollectionElements()
               // no tokenizing analyzer, so that the terms are whole (possibly normalized) values
               && !hasCustomAnalyzer();
    }

    /**
     * @return whether this index uses a custom (Lucene) index or query analyzer, i.e. one that may tokenize
     * a value into multiple terms. Indexes with only the non-tokenizing options (case_sensitive, normalize,
     * ascii) are not considered custom-analyzed.
     */
    private boolean hasCustomAnalyzer()
    {
        return config != null && (config.options.containsKey(LuceneAnalyzer.INDEX_ANALYZER)
                                  || config.options.containsKey(LuceneAnalyzer.QUERY_ANALYZER));
    }

    public boolean supports(Operator op)
    {
        if (op.isLike())
            return supportsLikeQueries();
        // Analyzed columns store the indexed result, so we are unable to compute raw equality.
        // The only supported operators are ANALYZER_MATCHES and BM25.
        if (op == Operator.ANALYZER_MATCHES) return isAnalyzed;
        // BM25 frequency calculations only work on non-collection columns because it assumes a 1:1 mapping from PrK
        // to frequency, but collections have mulitple documents.
        if (op == Operator.BM25) return isAnalyzed && !isCollection();

        // If the column is analyzed and the operator is EQ, we need to check if the analyzer supports it.
        // IN is a disjunction of EQs.
        if ((op == Operator.EQ || op == Operator.IN) && isAnalyzed && !analyzerFactory.supportsEquals())
            return false;

        // ANN is only supported against vectors.
        // BOUNDED_ANN is only supported against vectors with a Euclidean similarity function.
        // Vector indexes only support ANN and BOUNDED_ANN
        if (column.type instanceof VectorType)
            return op == Operator.ANN || (op == Operator.BOUNDED_ANN && hasEuclideanSimilarityFunc);
        if (op == Operator.ANN || op == Operator.BOUNDED_ANN)
            return false;

        // Only regular columns can be sorted by SAI (at least for now)
        if (op == Operator.ORDER_BY_ASC || op == Operator.ORDER_BY_DESC)
            return !isCollection()
                   && column.isRegular()
                   && !isAnalyzed
                   && !(column.type instanceof InetAddressType  // Possible, but need to add decoding logic based on
                                                                 // SAI's TypeUtil.encode method.
                         || column.type instanceof DecimalType   // Currently truncates to 24 bytes
                         || column.type instanceof IntegerType   // Currently truncates to 20 bytes
                         || TypeUtil.isCompositeOrFrozen(column.type)); // Terms don't sort in the type's order,
                                                                        // or differ from the cell value

        Expression.Op operator = Expression.Op.valueOf(op);
        if (indexesCollectionElements())
        {
            if (indexType == IndexTarget.Type.KEYS)
                return operator == Expression.Op.CONTAINS_KEY
                       || operator == Expression.Op.NOT_CONTAINS_KEY;
            if (indexType == IndexTarget.Type.VALUES)
                return operator == Expression.Op.CONTAINS_VALUE
                       || operator == Expression.Op.NOT_CONTAINS_VALUE;
            return indexType == IndexTarget.Type.KEYS_AND_VALUES &&
                   (operator == Expression.Op.EQ || operator == Expression.Op.NOT_EQ || operator == Expression.Op.RANGE);
        }
        if (indexType == IndexTarget.Type.FULL)
            return operator == Expression.Op.EQ;
        AbstractType<?> validator = getValidator();
        if (operator == Expression.Op.IN)
            return true;
        if (operator != Expression.Op.EQ && isEqOnlyType(validator)) return false;
        // RANGE only applicable to non-literal indexes
        return (operator != null) && !(TypeUtil.isLiteral(validator) && operator == Expression.Op.RANGE);
    }

    /**
     * Returns whether indexes on the given type support equality but no range or inequality searches.
     */
    public static boolean isEqOnlyType(AbstractType<?> type)
    {
        return TypeUtil.isIn(type, EQ_ONLY_TYPES);
    }

    public ByteBuffer getValueOf(DecoratedKey key, Row row, long nowInSecs)
    {
        if (row == null)
            return null;

        switch (column.kind)
        {
            case PARTITION_KEY:
                if (key == null)
                    return null;
                return partitionKeyType instanceof CompositeType
                       ? CompositeType.extractComponent(key.getKey(), column.position())
                       : key.getKey();
            case CLUSTERING:
                // skip indexing of static clustering when regular column is indexed
                return row.isStatic() ? null : row.clustering().bufferAt(column.position());

            // treat static cell retrieval the same was as regular
            // only if row kind is STATIC otherwise return null
            case STATIC:
                if (!row.isStatic())
                    return null;
            case REGULAR:
                Cell cell = row.getCell(column);
                return cell == null || !cell.isLive(nowInSecs) ? null : cell.buffer();

            default:
                return null;
        }
    }

    /**
     * Whether this context indexes or evaluates expressions on the keys, values or entries of a frozen collection, as
     * an index on them does (CASSANDRA-18492), or an unindexed context on its keys or values (see
     * {@link org.apache.cassandra.index.sai.plan.QueryController#determineIndexTargetType}).
     */
    public boolean isFrozenCollectionElements()
    {
        return TypeUtil.isFrozenCollection(column.type) && indexType.hasElementTarget();
    }

    /**
     * Whether the terms of this context are the elements, keys, values or entries of a collection, frozen or not (see
     * {@link #isFrozenCollectionElements()}), rather than whole values.
     */
    public boolean indexesCollectionElements()
    {
        return isNonFrozenCollection() || isFrozenCollectionElements();
    }

    /**
     * @return the terms of the collection of the row, see {@link #indexesCollectionElements()}
     */
    public Iterator<ByteBuffer> getValuesOf(DecoratedKey key, Row row, long nowInSecs)
    {
        if (row == null)
            return null;

        if (isFrozenCollectionElements())
        {
            ByteBuffer value = getValueOf(key, row, nowInSecs);
            return value == null ? null : TypeUtil.frozenCollectionIterator(column.type, value, indexType, this::logUnindexableMapEntry);
        }

        switch (column.kind)
        {
            // treat static cell retrieval the same was as regular
            // only if row kind is STATIC otherwise return null
            case STATIC:
                if (!row.isStatic())
                    return null;
            case REGULAR:
                return TypeUtil.collectionIterator(validator,
                                                   row.getComplexColumnData(column),
                                                   column,
                                                   indexType,
                                                   nowInSecs,
                                                   this::logUnindexableMapEntry);

            default:
                return null;
        }
    }

    /**
     * Whether the row has what a negation on this collection is about: the collection, with a live element if it isn't
     * frozen, or for {@code m[k] != v} on an entries index, a live entry of key {@code k}.
     */
    public boolean hasNegatedElement(DecoratedKey key, @Nullable Row row, Expression negation, long nowInSecs)
    {
        if (row == null || (column.isStatic() && !row.isStatic()))
            return false;

        boolean isEntryNegation = indexType == IndexTarget.Type.KEYS_AND_VALUES && negation.getOp() == Expression.Op.NOT_EQ;
        if (TypeUtil.isFrozenCollection(column.type))
        {
            ByteBuffer value = getValueOf(key, row, nowInSecs);
            if (value == null || !isEntryNegation)
                return value != null;
            MapType<?, ?> mapType = (MapType<?, ?>) column.type.unwrap();
            ByteBuffer mapKey = CompositeType.extractComponent(negation.lower.value.raw, 0);
            return mapType.getSerializer().getSerializedValue(value, mapKey, mapType.getKeysType()) != null;
        }

        if (isEntryNegation)
        {
            ByteBuffer mapKey = CompositeType.extractComponent(negation.lower.value.raw, 0);
            Cell<?> cell = row.getCell(column, CellPath.create(mapKey));
            return cell != null && cell.isLive(nowInSecs);
        }

        ComplexColumnData data = row.getComplexColumnData(column);
        if (data != null)
        {
            for (Cell<?> cell : data)
            {
                if (cell.isLive(nowInSecs))
                    return true;
            }
        }
        return false;
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add("columnName", getColumnName())
                          .add("indexName", getIndexName())
                          .toString();
    }

    public boolean isLiteral()
    {
        return TypeUtil.isLiteral(getValidator());
    }

    public boolean isVector()
    {
        //VSTODO probably move this down to TypeUtils eventually
        return getValidator().isVector();
    }

    /**
     * Logs that the given map entry isn't indexed, because its key or its value is too large to be part of an entry
     * term (see {@link TypeUtil#fitsMapEntryTerm(Cell)}). Client writes of such entries are
     * rejected (see {@link #validateIndexableMapEntries(Row)}), but those written otherwise, or before that
     * validation, still reach the index, which leaves them out like other oversized terms.
     */
    private void logUnindexableMapEntry(Cell<?> cell)
    {
        logUnindexableMapEntry(cell.path().get(0), cell.buffer());
    }

    private void logUnindexableMapEntry(ByteBuffer key, ByteBuffer value)
    {
        noSpamLogger.warn(logMessage(MAP_ENTRY_OVERSIZE_LOG_MESSAGE), getColumnName(), describeOversizedMapEntry(key, value));
    }

    /**
     * Describes what is too large in the given map entry for this entries index: e.g. "its key is 65536 bytes, more
     * than the 65534 bytes an entry key can hold". The sizes are those the index holds (see
     * {@link TypeUtil#mapEntryKeySize}), with the written size when it differs.
     */
    private String describeOversizedMapEntry(ByteBuffer key, ByteBuffer value)
    {
        List<String> parts = new ArrayList<>(2);
        int keySize = TypeUtil.mapEntryKeySize(key, validator);
        if (keySize > TypeUtil.MAX_MAP_ENTRY_KEY_SIZE)
            parts.add(String.format("its key is %s, more than the %d bytes an entry key can hold",
                                    describeSize(keySize, key.remaining()),
                                    TypeUtil.MAX_MAP_ENTRY_KEY_SIZE));
        int valueSize = TypeUtil.mapEntryValueSize(value, validator);
        if (valueSize > TypeUtil.MAX_MAP_ENTRY_VALUE_SIZE)
            parts.add(String.format("its value is %s, more than the %d bytes an entry value can hold",
                                    describeSize(valueSize, value.remaining()),
                                    TypeUtil.MAX_MAP_ENTRY_VALUE_SIZE));
        return String.join(", and ", parts);
    }

    private static String describeSize(int indexedSize, int writtenSize)
    {
        return indexedSize == writtenSize
               ? indexedSize + " bytes"
               : String.format("%d bytes in canonical form (%d bytes as written)", indexedSize, writtenSize);
    }

    /**
     * Rejects a write of a map entry that an entries index can't hold: its key over
     * {@link TypeUtil#MAX_MAP_ENTRY_KEY_SIZE} or its value over {@link TypeUtil#MAX_MAP_ENTRY_VALUE_SIZE} bytes in
     * canonical form (see {@link TypeUtil#isIndexableMapEntry}). Not a size limit a guardrail or property can change.
     *
     * @param row a row of a client mutation, possibly the static row, or {@code null}
     */
    public void validateIndexableMapEntries(DecoratedKey key, @Nullable Row row)
    {
        if (row == null || indexType != IndexTarget.Type.KEYS_AND_VALUES)
            return;

        if (isFrozenCollectionElements())
        {
            ByteBuffer value = getValueOf(key, row, FBUtilities.nowInSeconds());
            if (value == null || !value.hasRemaining())
                return;

            List<ByteBuffer> keysAndValues = ((CollectionType<?>) column.type.unwrap()).unpack(value, ByteBufferAccessor.instance);
            for (int i = 0; i < keysAndValues.size(); i += 2)
                validateIndexableMapEntry(keysAndValues.get(i), keysAndValues.get(i + 1));
            return;
        }

        if (!isNonFrozenCollection())
            return;

        ComplexColumnData data = row.getComplexColumnData(column);
        if (data == null)
            return;

        for (Cell<?> cell : data)
        {
            if (!cell.isTombstone())
                validateIndexableMapEntry(cell.path().get(0), cell.buffer());
        }
    }

    private void validateIndexableMapEntry(ByteBuffer key, ByteBuffer value)
    {
        if (!TypeUtil.isIndexableMapEntry(key, value, validator))
            throw new InvalidRequestException(String.format(MAP_ENTRY_OVERSIZE_ERROR_MESSAGE,
                                                            column.name,
                                                            getIndexName(),
                                                            describeOversizedMapEntry(key, value)));
    }

    /**
     * The legacy {@code cassandra.sai.validate_max_term_size_at_coordinator} property, or null if it isn't set, for
     * {@link #validate(DecoratedKey, Row, ClientState, Boolean)}.
     */
    @Nullable
    public static Boolean validateMaxTermSizeAtCoordinator()
    {
        return SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR.isPresent() ? SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR.getBoolean() : null;
    }

    /**
     * Validates the given row of a mutation at the coordinator: its terms are checked with the term size guardrail,
     * unless the legacy {@code cassandra.sai.validate_max_term_size_at_coordinator} property is set: {@code true}
     * rejects any term over {@link #maxTermSize()} whoever writes it, {@code false} checks nothing.
     *
     * @param validateMaxTermSize the value of the legacy property, see {@link #validateMaxTermSizeAtCoordinator()}
     */
    public void validate(DecoratedKey key, Row row, @Nullable ClientState state, @Nullable Boolean validateMaxTermSize)
    {
        validateIndexableMapEntries(key, row);

        // Validate the size of the inserted term.
        if (validateMaxTermSize == null)
            guardTermSizeForRow(key, row, state);
        else if (validateMaxTermSize)
            validateMaxTermSizeForRow(key, row);

        // Verify vector is valid.
        if (isVector())
        {
            float[] value = TypeUtil.decomposeVector(getValidator(), getValueOf(key, row, FBUtilities.nowInSeconds()));
            if (value != null)
                VectorValidation.validateIndexable(value, vectorSimilarityFunction);
        }
    }

    public void validate(RowFilter rowFilter)
    {
        // Only iterate over the top level expressions because that is where the ANN and BM25 expressions are located.
        for (RowFilter.Expression expression : rowFilter.root.expressions())
        {
            if (!expression.column().equals(column))
                continue;

            Operator operator = expression.operator();

            // We cannot use indexes for both filtering and sorting, it's either sort-then-filter or filter-then-sort.
            // We should reject index hints asking to include indexes for both sorting and filtering.
            if (operator.isOrderBy()
                && rowFilter.indexHints.includes(config.name)
                && rowFilter.indexHints.included.size() > 1)
            {
                throw new InvalidRequestException(MULTIPLE_HINTS_WITH_ORDER_BY_ERROR_MESSAGE);
            }

            switch (operator)
            {
                case ANN:
                    float[] value = TypeUtil.decomposeVector(getValidator(), expression.getIndexValue());
                    VectorValidation.validateIndexable(value, vectorSimilarityFunction);
                    return;
                case BM25:
                    if (version().onOrAfter(Version.BM25_EARLIEST))
                        return;
                    throw new InvalidRequestException(String.format(INDEX_VERSION_DOES_NOT_SUPPORT_BM25, getIndexName()));
                default:
                    return;
            }
        }
    }

    public boolean equals(Object obj)
    {
        if (obj == this)
            return true;

        if (!(obj instanceof IndexContext))
            return false;

        IndexContext other = (IndexContext) obj;

        return Objects.equals(column, other.column) &&
               Objects.equals(indexType, other.indexType) &&
               Objects.equals(config, other.config) &&
               Objects.equals(partitionKeyType, other.partitionKeyType) &&
               Objects.equals(clusteringComparator, other.clusteringComparator);
    }

    public int hashCode()
    {
        return Objects.hash(column, indexType, config, partitionKeyType, clusteringComparator);
    }

    /**
     * A helper method for constructing consistent log messages for specific column indexes.
     *
     * Example: For the index "idx" in keyspace "ks" on table "tb", calling this method with the raw message
     * "Flushing new index segment..." will produce...
     *
     * "[ks.tb.idx] Flushing new index segment..."
     *
     * @param message The raw content of a logging message, without information identifying it with an index.
     *
     * @return A log message with the proper keyspace, table and index name prepended to it.
     */
    public String logMessage(String message)
    {
        // Index names are unique only within a keyspace.
        return String.format("[%s.%s.%s] %s", keyspace, table, config == null ? "?" : config.name, message);
    }

    /**
     * @return the indexes that are built on the given SSTables on the left and corrupted indexes'
     * corresponding contexts on the right
     */
    public Pair<Set<SSTableIndex>, Set<SSTableContext>> getBuiltIndexes(Collection<SSTableContext> sstableContexts, boolean validate)
    {
        Set<SSTableIndex> valid = ConcurrentHashMap.newKeySet();
        Set<SSTableContext> invalid = ConcurrentHashMap.newKeySet();

        sstableContexts.stream().parallel().forEach(context -> {
            if (context.sstable.isMarkedCompacted())
                return;

            var perSSTableComponents = context.usedPerSSTableComponents();
            var perIndexComponents = perSSTableComponents.indexDescriptor().perIndexComponents(this);
            if (!perSSTableComponents.isComplete() && perIndexComponents.isComplete())
            {
                // Our components are complete, but the per-SSTable components they go with are gone since the context
                // was created (without immutable components, a full rebuild of another index deletes them before it
                // writes them again): we can't serve the SSTable, and must not stay queryable without it (see
                // SSTableContextManager#update for the same when the context is created).
                logger.warn(logMessage("The per-SSTable index components of SSTable {} are gone (a full rebuild of another index " +
                                       "deletes them, without immutable components), so the index can't serve it: it is " +
                                       "non-queryable until it is rebuilt (nodetool rebuild_index {} {} {})"),
                            context.descriptor(), keyspace, table, getIndexName());
                invalid.add(context);
                return;
            }
            if (!perSSTableComponents.isComplete() || !perIndexComponents.isComplete())
            {
                logger.debug(logMessage("An on-disk index build for SSTable {} has not completed (per-index components={})."), context.descriptor(), perIndexComponents.all());
                return;
            }

            // Refused until rebuilt: builds consider them unbuilt (see IndexDescriptor#isIndexBuildCompleteOnDisk)
            if (IndexDescriptor.hasObsoleteEncoding(perIndexComponents))
            {
                logger.error(logMessage("The index of SSTable {} was written with an obsolete encoding (the reversed " +
                                        "encoding of a DESC decimal clustering column) and can't be used. It will " +
                                        "be rebuilt by the next initial build of the index, on restart, or by " +
                                        "nodetool rebuild_index."), context.descriptor());
                invalid.add(context);
                return;
            }

            try
            {
                if (validate)
                {
                    if (!perIndexComponents.validateComponents(context.sstable, cfs.getTracker(), false, false))
                    {
                        // Note that a precise warning is already logged by the validation if there is an issue.
                        invalid.add(context);
                        return;
                    }
                }

                SSTableIndex index = new SSTableIndex(context, perIndexComponents);
                if (SAI_INDEX_READS_DISABLED.getBoolean())
                {
                    logger.debug(logMessage("Skipped loading index for SSTable {} as it's disabled by {}"), context.descriptor(), SAI_INDEX_READS_DISABLED.getKey());
                }
                else
                {
                    long count = context.primaryKeyMapFactory().count();
                    if (count > 0)
                        logger.debug(logMessage("Successfully loaded index for SSTable {} with {} rows."), context.descriptor(), count);
                    else
                        logger.debug(logMessage("Skipped loading index for SSTable {} as it is empty."), context.descriptor());
                }

                // Try to add new index to the set, if set already has such index, we'll simply release and move on.
                // This covers situation when SSTable collection has the same SSTable multiple
                // times because we don't know what kind of collection it actually is.
                if (!valid.add(index))
                    index.release();
            }
            catch (Throwable e)
            {
                // Components that pass validation but turn out to be corrupt when loaded are invalidated, so the
                // index is rebuilt for this SSTable: Apache Cassandra's too, and segments whose row IDs aren't in
                // the per-SSTable components (see SegmentMetadata). Other failures say nothing about the components:
                // the SSTable is left out of the view, and the initial build fails (see
                // StorageAttachedIndex#findNonIndexedSSTables).
                if (!(e instanceof Error) && isCorruption(e))
                {
                    try
                    {
                        perIndexComponents.invalidate(context.sstable, cfs.getTracker());
                    }
                    catch (Throwable t)
                    {
                        e.addSuppressed(t);
                    }
                }
                logger.error(logMessage("Failed to update per-column components for SSTable {}"), context.descriptor(), e);
                invalid.add(context);
            }
        });

        return Pair.create(valid, invalid);
    }

    /**
     * @return whether the failure to open index components, or one of its causes, means they are corrupt: a
     * {@link CorruptIndexException}, an {@link EOFException} (truncated) or a {@link CorruptSSTableException}
     */
    private static boolean isCorruption(Throwable failure)
    {
        for (Throwable t = failure; t != null; t = t.getCause())
        {
            if (t instanceof CorruptIndexException
                || t instanceof EOFException
                || t instanceof CorruptSSTableException)
                return true;
            if (t.getCause() == t)
                break;
        }
        return false;
    }

    /**
     * @return the number of indexed rows in this index (aka. pair of term and rowId)
     */
    public long getCellCount()
    {
        return getView().getIndexes()
                        .stream()
                        .mapToLong(SSTableIndex::getRowCount)
                        .sum();
    }

    /**
     * @return the total size (in bytes) of per-column index components
     */
    public long diskUsage()
    {
        return getView().getIndexes()
                        .stream()
                        .mapToLong(SSTableIndex::sizeOfPerColumnComponents)
                        .sum();
    }

    /**
     * @return the total memory usage (in bytes) of per-column index on-disk data structure
     */
    public long indexFileCacheSize()
    {
        return getView().getIndexes()
                        .stream()
                        .mapToLong(SSTableIndex::indexFileCacheSize)
                        .sum();
    }

    public IndexFeatureSet indexFeatureSet()
    {
        IndexFeatureSet.Accumulator accumulator = new IndexFeatureSet.Accumulator(version);
        getView().getIndexes().stream().map(SSTableIndex::indexFeatureSet).forEach(set -> accumulator.accumulate(set));
        return accumulator.complete();
    }
}
