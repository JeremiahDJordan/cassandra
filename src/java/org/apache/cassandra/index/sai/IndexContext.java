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
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.guardrails.GuardrailsConfig;
import org.apache.cassandra.db.guardrails.MaxThreshold;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.analyzer.ByteLimitedMaterializer;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.index.sai.disk.format.ComponentsContext;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.IndexWriterConfig;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.disk.vector.VectorValidation;
import org.apache.cassandra.index.sai.geo.GeoShape;
import org.apache.cassandra.index.sai.geo.GeoText;
import org.apache.cassandra.index.sai.geo.GeoUtils;
import org.apache.cassandra.index.sai.iterators.KeyRangeAntiJoinIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeUnionIterator;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.memory.MemtableKeyRangeIterator;
import org.apache.cassandra.index.sai.memory.TrieMemtableIndex;
import org.apache.cassandra.index.sai.metrics.AbstractMetrics;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;
import org.apache.cassandra.index.sai.metrics.IndexMetrics;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.index.sai.view.IndexViewManager;
import org.apache.cassandra.index.sai.view.View;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.serializers.ListSerializer;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MonotonicClock;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.util.ByteBlockPool;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_LITERAL_PREFIX_BYTES;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MAX_ANALYZED_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MAX_FROZEN_TERM_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MAX_STRING_TERM_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MAX_VECTOR_TERM_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_INDEX_READS_DISABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_INDEX_METRICS_ENABLED;
import org.apache.cassandra.index.sai.plan.QueryController;

/**
 * Manage metadata for each column index.
 */
public class IndexContext implements ComponentsContext
{
    private static final Logger logger = LoggerFactory.getLogger(IndexContext.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    // The values of the legacy cassandra.sai.max_*_size_kb system properties. A term size limit only uses them if the
    // property is set, or if the corresponding guardrail is disabled: see #maxTermSize().
    public static final int MAX_STRING_TERM_SIZE = SAI_MAX_STRING_TERM_SIZE.getInt() * 1024;
    public static final int MAX_FROZEN_TERM_SIZE = SAI_MAX_FROZEN_TERM_SIZE.getInt() * 1024;
    public static final int MAX_VECTOR_TERM_SIZE = SAI_MAX_VECTOR_TERM_SIZE.getInt() * 1024;
    public static final int MAX_ANALYZED_SIZE = SAI_MAX_ANALYZED_SIZE.getInt() * 1024;
    public static final int DEFAULT_JA_MAX_ANALYZED_SIZE = 1024 * 1024;
    public static final int MIN_LITERAL_PREFIX_BYTES = 4;
    private static final int INITIAL_LITERAL_PREFIX_BYTES = literalPrefixBytes();
    // The largest term RAMStringIndexer's BytesRefHash holds; larger ones would fail flushes and compactions.
    public static final long MAX_ON_DISK_TERM_SIZE = ByteBlockPool.BYTE_BLOCK_SIZE - 2;
    private static final String INVALID_PLACE_MESSAGE =
    "Cannot write a point to column %s, which has the storage-attached index %s, with a longitude that isn't between -180 " +
    "and 180 degrees or a latitude that isn't between -90 and 90: got longitude %s and latitude %s";
    private static final String INVALID_SHAPE_MESSAGE =
    "Cannot write a line or polygon to column %s, which has the storage-attached index %s, with a longitude that isn't " +
    "between -180 and 180 degrees or a latitude that isn't between -90 and 90";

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

    private static final String MAP_ENTRY_OVERSIZE_LOG_MESSAGE =
    "Can't add an entry of map column {} to its ENTRIES index: {}.";
    private static final String MAP_ENTRY_OVERSIZE_ERROR_MESSAGE =
    "An entry of map column %s is too large for the ENTRIES index %s: %s.";

    private static final String ANALYZED_TERM_OVERSIZE_ERROR_MESSAGE =
    "Term's analyzed size for column %s exceeds the cumulative limit for index. Max allowed size %s.";

    public static final String MULTIPLE_HINTS_WITH_ORDER_BY_ERROR_MESSAGE =
    "Index hints including a SAI index used for ORDER BY cannot include any other index";

    public static final String UNINDEXED_EMPTY_VALUE_ERROR_MESSAGE =
    "Index %s doesn't index empty values, so it can't find the rows where %s is or holds an empty value: once " +
    "all nodes are upgraded, add ALLOW FILTERING WITH excluded_indexes = {%s} to filter the rows without it";

    public static final String ENABLE_SEGMENT_COMPACTION_OPTION_NAME = "enable_segment_compaction";

    private final AbstractType<?> partitionKeyType;
    private final ClusteringComparator clusteringComparator;

    private final String keyspace;
    private final String table;
    private final TableId tableId;
    private final ColumnMetadata column;
    private final IndexTarget.Type indexType;
    private final AbstractType<?> validator;
    /** Whether the column is a text and the {@link #validator} is the type of its places, see {@link GeoText}. */
    private final boolean hasPlacesAsText;
    private final ColumnFamilyStore cfs;

    // Config can be null if the column context is "fake" (i.e. created for a filtering expression).
    private final IndexMetadata config;
    private final VectorSimilarityFunction vectorSimilarityFunction;

    private final ConcurrentMap<Memtable, MemtableIndex> liveMemtables = new ConcurrentHashMap<>();
    private final Set<Descriptor> failedMerges = ConcurrentHashMap.newKeySet();

    private final IndexViewManager viewManager;
    @SuppressWarnings("OptionalUsedAsFieldOrParameterType")
    private final Optional<IndexMetrics> indexMetrics;
    private final ColumnQueryMetrics columnQueryMetrics;
    private final IndexWriterConfig indexWriterConfig;
    private final boolean isAnalyzed;
    private final boolean isNonTokenizingAnalyzed;
    private final boolean isAnalyzedMapEntries;
    private final boolean hasEuclideanSimilarityFunc;
    private final AbstractAnalyzer.AnalyzerFactory analyzerFactory;
    private final AbstractAnalyzer.AnalyzerFactory queryAnalyzerFactory;
    // only used for AbstractAnalyzer#normalize, which keeps no state, so queries can share it
    @Nullable
    private final AbstractAnalyzer sortKeyNormalizer;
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
        this.hasPlacesAsText = config != null && GeoText.hasPlaces(config.options);
        this.validator = config == null ? TypeUtil.cellValueType(column, indexType) : TypeUtil.indexedType(column, indexType, config.options);
        this.cfs = cfs;

        String columnName = column.name.toString();
        this.isAnalyzedMapEntries = config != null
                                    && isAnalyzedMapEntries(validator, config.options)
                                    && hasValidMapEntriesAnalyzers(config);

        if (config != null)
        {
            String fullIndexName = String.format("%s.%s.%s", this.keyspace, this.table, this.config.name);
            this.indexWriterConfig = IndexWriterConfig.fromOptions(fullIndexName, validator, config.options);
            this.isAnalyzed = AbstractAnalyzer.isAnalyzed(config.options);
            this.isNonTokenizingAnalyzed = this.isAnalyzed && !config.options.containsKey(LuceneAnalyzer.INDEX_ANALYZER);
            // map entries whose analyzers aren't valid are indexed as they are
            Map<String, String> analyzerOptions = isAnalyzedMapEntries || !isAnalyzedMapEntries(validator, config.options)
                                                  ? config.options
                                                  : Collections.emptyMap();
            this.analyzerFactory = AbstractAnalyzer.fromOptions(columnName, validator, analyzerOptions);
            this.queryAnalyzerFactory = AbstractAnalyzer.hasQueryAnalyzer(analyzerOptions)
                                        ? AbstractAnalyzer.fromOptionsQueryAnalyzer(validator, analyzerOptions)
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
            this.isNonTokenizingAnalyzed = false;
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

        this.sortKeyNormalizer = isAnalyzed ? analyzerFactory.create() : null;

        CassandraRelevantProperties maxTermSizeProperty;
        if (isVector())
        {
            this.termSizeGuardrail = Guardrails.saiVectorTermSize;
            this.termSizeFailThreshold = GuardrailsConfig::getSaiVectorTermSizeFailThreshold;
            maxTermSizeProperty = SAI_MAX_VECTOR_TERM_SIZE;
        }
        else if (isFrozen())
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
        if (usesLiteralPrefix(version()))
            literalPrefixBytes();

        logger.debug(logMessage("Initialized index context with index writer config: {}"), indexWriterConfig);
    }

    /**
     * @return the version of the table of this index (see {@link StorageAttachedIndexGroup#currentVersion}), or that
     * of the keyspace for a context that isn't for an index of a table with SAI indexes
     */
    public Version version()
    {
        StorageAttachedIndexGroup group = config == null ? null : StorageAttachedIndexGroup.getIndexGroup(cfs);
        return group == null ? Version.current(keyspace) : group.version();
    }

    public AbstractType<?> keyValidator()
    {
        return partitionKeyType;
    }

    public PrimaryKey.Factory keyFactory()
    {
        return version().onDiskFormat().newPrimaryKeyFactory(clusteringComparator);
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

    /**
     * @return the memtable index of the provided memtable, created with the version of the memtable. Only a memtable
     * from before the index was added can have a version that can't write it; its index is created with the latest
     * version, and the initial build of the index flushes that memtable from its rows.
     */
    public MemtableIndex initializeMemtableIndex(Memtable memtable)
    {
        return liveMemtables.computeIfAbsent(memtable, mt -> {
            StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
            Version version = group == null ? Version.current(keyspace) : group.memtableVersion(mt);
            return MemtableIndex.createIndex(this, mt, version.canWrite(this) ? version : Version.latestFor(getValidator()));
        });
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
        // post-filtering rejects, the same as a value that expires after it was indexed. The vector of a regular or
        // static column is the exception: its index moves the row to the vector of the live cell, without old values.
        if (indexesVectorCells())
        {
            Cell<?> cell = vectorCell(row);
            if (cell != null)
                ((VectorMemtableIndex) target).updateRowVector(key, row.clustering(), vectorOf(key, cell), mt, opGroup, graphInserts);
        }
        else if (isNonFrozenCollection())
        {
            Iterator<ByteBuffer> bufferIterator = getValuesOf(row, 0);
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

    /**
     * The size of a term as the sstable index writers of the given version hold it: map entries are byte-comparable
     * encoded, larger.
     */
    private long onDiskTermSize(ByteBuffer term, Version version)
    {
        int size = term.remaining();
        if (!TypeUtil.isComposite(getValidator()) || size <= MAX_ON_DISK_TERM_SIZE / 2)
            return size;
        return ByteComparable.length(version.onDiskFormat().encodeForTrie(term, getValidator()),
                                     TypeUtil.byteComparableVersionForTermsData(version));
    }

    /** Whether the term is within {@link #maxTermSize()} and, unless a vector, what the sstable index writers hold. */
    private boolean fitsMaxTermSize(ByteBuffer term, long maxTermSize, Version version)
    {
        return term.remaining() <= maxTermSize && (isVector() || onDiskTermSize(term, version) <= MAX_ON_DISK_TERM_SIZE);
    }

    /**
     * The term this index holds for the given value: {@link TypeUtil#asIndexBytes}, or the value as written for a
     * literal whose canonical form doesn't fit {@link #maxTermSize()} or the sstable index writers while the value as
     * written does (queries search both forms, see {@link Expression#withUncanonicalizedBounds}).
     */
    public ByteBuffer asIndexTerm(ByteBuffer value, Version version)
    {
        ByteBuffer term = TypeUtil.asIndexBytes(value, getValidator());
        if (term == value || term == null || !isLiteral())
            return term;

        long maxTermSize = maxTermSize();
        return !fitsMaxTermSize(term, maxTermSize, version) && fitsMaxTermSize(value, maxTermSize, version) ? value : term;
    }

    /**
     * Maximum cumulative size in bytes of analyzed tokens indexed for a single value in the given version.
     */
    public static long maxAnalyzedSize(Version version)
    {
        if (SAI_MAX_ANALYZED_SIZE.isPresent())
            return SAI_MAX_ANALYZED_SIZE.getInt() * 1024L;
        return version.onOrAfter(Version.JA) ? DEFAULT_JA_MAX_ANALYZED_SIZE : MAX_ANALYZED_SIZE;
    }

    /**
     * Maximum byte length of indexed prefixes for long non-analyzed and non-tokenizing text and ASCII literals on format JA.
     */
    public static int literalPrefixBytes()
    {
        int bytes = SAI_LITERAL_PREFIX_BYTES.getInt();
        if (bytes < MIN_LITERAL_PREFIX_BYTES)
            throw new IllegalArgumentException(SAI_LITERAL_PREFIX_BYTES.getKey() + " must be at least " + MIN_LITERAL_PREFIX_BYTES + ", got " + bytes);
        return bytes;
    }

    /**
     * Whether this index truncates long non-analyzed or non-tokenizing normalized text or ASCII values to
     * UTF-8 prefixes in the given version.
     */
    public boolean usesLiteralPrefix(Version version)
    {
        return version.onOrAfter(Version.JA)
               && !hasPositions()
               && (!isAnalyzed || isNonTokenizingAnalyzed)
               && TypeUtil.isUTF8OrAscii(getValidator());
    }

    /**
     * Returns the largest length at or below {@code maxBytes} that ends on a UTF-8 codepoint boundary.
     */
    public static int truncatedUtf8Length(ByteBuffer value, int maxBytes)
    {
        int len = value.remaining();
        if (len <= maxBytes)
            return len;
        int pos = value.position();
        int cut = maxBytes;
        int minCut = Math.max(0, maxBytes - 3);
        while (cut > minCut && (value.get(pos + cut) & 0xC0) == 0x80)
            cut--;
        return cut;
    }

    /**
     * Returns the largest length at or below {@code maxBytes} that ends on a UTF-8 codepoint boundary.
     */
    public static int truncatedUtf8Length(byte[] bytes, int off, int len, int maxBytes)
    {
        if (len <= maxBytes)
            return len;
        int cut = maxBytes;
        int minCut = Math.max(0, maxBytes - 3);
        while (cut > minCut && (bytes[off + cut] & 0xC0) == 0x80)
            cut--;
        return cut;
    }

    /**
     * Returns {@code value} if its length is within {@code maxBytes}, or a zero-copy prefix slice ending
     * on a UTF-8 codepoint boundary.
     */
    public static ByteBuffer truncateUtf8Prefix(ByteBuffer value, int maxBytes)
    {
        int cut = truncatedUtf8Length(value, maxBytes);
        if (cut == value.remaining())
            return value;
        ByteBuffer dup = value.duplicate();
        dup.limit(dup.position() + cut);
        return dup;
    }

    /**
     * Returns {@code bytes} if its length is within {@code maxBytes}, or a prefix copy ending on a UTF-8
     * codepoint boundary.
     */
    public static byte[] truncateUtf8Prefix(byte[] bytes, int maxBytes)
    {
        int cut = truncatedUtf8Length(bytes, 0, bytes.length, maxBytes);
        return cut == bytes.length ? bytes : Arrays.copyOf(bytes, cut);
    }

    /**
     * Returns {@code bytes} if its length is within {@code maxBytes}, or a copy of its first {@code maxBytes} bytes.
     */
    public static byte[] rawPrefix(byte[] bytes, int maxBytes)
    {
        return bytes.length <= maxBytes ? bytes : Arrays.copyOf(bytes, maxBytes);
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
     * leaves it out exactly as the sstable index writers do (see {@link #validateMaxTermSize}).
     * Other values are returned as they are: the memtable index checks their (analyzed) terms itself.
     */
    @Nullable
    private ByteBuffer withoutOversizedVector(DecoratedKey key, @Nullable ByteBuffer value)
    {
        if (value == null || !isVector() || validateMaxTermSize(key, value, version()))
            return value;
        return null;
    }

    /**
     * Applies the term size guardrail of this index to the terms of the given row written by a client mutation: warns
     * the client about terms over its warning threshold, and rejects the mutation if a term is over its failure
     * threshold, so that the write doesn't succeed without being fully indexed (CASSANDRA-19493).
     *
     * @throws org.apache.cassandra.db.guardrails.GuardrailViolatedException if a term is over the failure threshold
     */
    private void guardTermSizeForRow(DecoratedKey key, Row row, @Nullable ClientState state)
    {
        // Like any guardrail, these don't apply to superusers and internal writes, nor to the anonymous user when
        // authentication is disabled (whatever cassandra.enable_guardrails_for_anonymous_user says).
        if (state != null && (state.isSuper() || state.isSystem()))
            return;

        if (isNonFrozenCollection())
        {
            Iterator<ByteBuffer> bufferIterator = getValuesOf(row, FBUtilities.nowInSeconds());
            while (bufferIterator != null && bufferIterator.hasNext())
                guardTermSizeForCell(bufferIterator.next(), state);
        }
        else
        {
            guardTermSizeForCell(getValueOf(key, row, FBUtilities.nowInSeconds()), state);
        }
    }

    private void guardTermSizeForCell(@Nullable ByteBuffer cellBuffer, @Nullable ClientState state)
    {
        if (cellBuffer == null || cellBuffer.remaining() == 0)
            return;

        // Only literal and vector terms have a max term size: the others are indexed with a fixed size (see
        // TypeUtil#asIndexBytes), whatever the size of the value, so only the guardrail applies to them.
        Version version = version();
        long maxTermSize = maxTermSize();
        long maxAnalyzedSize = maxAnalyzedSize(version);
        boolean usesLiteralPrefix = usesLiteralPrefix(version);
        int literalPrefixBytes = usesLiteralPrefix ? literalPrefixBytes() : 0;
        boolean hasMaxTermSize = (isLiteral() || isVector()) && (state == null || state.isOrdinaryUser());
        if (isAnalyzed)
        {
            if (usesLiteralPrefix)
            {
                // A non-tokenizing analyzer produces at most one term, truncated to literalPrefixBytes.
                if ((!hasMaxTermSize || literalPrefixBytes <= maxTermSize)
                    && !termSizeGuardrail.triggersOn(literalPrefixBytes, state))
                    return;
            }
            else
            {
                // An analyzer can make a term larger than the value, so its terms are checked unless it bounds them by the
                // size of the value under every limit below. Analyzers with a bound only take text, whose on-disk size is
                // its size.
                long maxTermsBound = analyzerFactory.maxTermsSize(cellBuffer.remaining());
                long maxTermBound = analyzerFactory.maxTermSize(cellBuffer.remaining());
                if (maxTermsBound >= 0 && maxTermsBound < maxAnalyzedSize
                    && (!hasMaxTermSize || maxTermBound <= maxTermSize)
                    && !termSizeGuardrail.triggersOn(maxTermBound, state))
                    return;
            }
        }
        else
        {
            ByteBuffer checked = usesLiteralPrefix ? truncateUtf8Prefix(cellBuffer, literalPrefixBytes) : cellBuffer;
            boolean overMaxTermSize = hasMaxTermSize && !fitsMaxTermSize(checked, maxTermSize, version);
            if (!overMaxTermSize && !termSizeGuardrail.triggersOn(checked.remaining(), state))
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
                if (usesLiteralPrefix)
                    term = truncateUtf8Prefix(term, literalPrefixBytes);
                int size = term.remaining();
                termCount++;
                termsSize += size;

                // A term under the failure threshold may still be over the max term size, if a legacy system property
                // lowers it, if the guardrail is disabled, or if it's more than the sstable index writers can hold:
                // reject it too, rather than not index it. The term may be larger than the value (lower-casing or
                // normalizing can add bytes), so this doesn't depend on the size of the value.
                if (hasMaxTermSize && !fitsMaxTermSize(term, maxTermSize, version) && !termSizeGuardrail.failsOn(size, state))
                    throw new InvalidRequestException(
                        String.format(TERM_OVERSIZE_ERROR_MESSAGE,
                                      column.name,
                                      FBUtilities.prettyPrintMemory(Math.max(size, onDiskTermSize(term, version))),
                                      FBUtilities.prettyPrintMemory(maxTermSize)));

                termSizeGuardrail.guard(size, getColumnName(), false, state);
            }

            // A value whose analyzed terms add up to the max analyzed size is accepted, but not indexed (see
            // ByteLimitedMaterializer): tell the client, since we've analyzed the value anyway.
            if (ByteLimitedMaterializer.exceedsMaxAnalyzedSize(termCount, termsSize, maxAnalyzedSize))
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
        if (isNonFrozenCollection())
        {
            Iterator<ByteBuffer> bufferIterator = getValuesOf(row, FBUtilities.nowInSeconds());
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

        Version version = version();
        long maxAnalyzedSize = maxAnalyzedSize(version);
        boolean usesLiteralPrefix = usesLiteralPrefix(version);
        int literalPrefixBytes = usesLiteralPrefix ? literalPrefixBytes() : 0;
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
                if (usesLiteralPrefix)
                    term = truncateUtf8Prefix(term, literalPrefixBytes);
                int size = term.remaining();
                if (!validateMaxTermSize(key, term, version))
                {
                    String error = String.format(TERM_OVERSIZE_ERROR_MESSAGE,
                                                 column.name,
                                                 FBUtilities.prettyPrintMemory(Math.max(size, onDiskTermSize(term, version))),
                                                 FBUtilities.prettyPrintMemory(maxTermSize()));
                    throw new InvalidRequestException(error);
                }

                tokenCount++;
                bytesCount += size;
                if (ByteLimitedMaterializer.exceedsMaxAnalyzedSize(tokenCount, bytesCount, maxAnalyzedSize))
                {
                    String error = String.format(ANALYZED_TERM_OVERSIZE_ERROR_MESSAGE,
                                                 column.name, FBUtilities.prettyPrintMemory(maxAnalyzedSize));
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
     * Validates the size of a term being indexed in the given version against {@link #maxTermSize()}, logging oversized
     * terms.
     * @return true if given term is valid and can be indexed; otherwise false.
     */
    public boolean validateMaxTermSize(DecoratedKey key, ByteBuffer term, Version version)
    {
        // these terms are always small, but can come together
        if (TypeUtil.isLineOrPolygon(getValidator()))
            return true;

        long maxTermSize = maxTermSize();
        if (!fitsMaxTermSize(term, maxTermSize, version))
        {
            noSpamLogger.warn(logMessage(TERM_OVERSIZE_LOG_MESSAGE),
                              getColumnName(),
                              keyValidator().getString(key.getKey()),
                              FBUtilities.prettyPrintMemory(Math.max(term.remaining(),
                                                                     isVector() ? 0 : onDiskTermSize(term, version))),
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
        MemtableIndex target = liveMemtables.get(memtable);
        if (target == null)
            return;

        if (target.version().equals(Version.AA))
        {
            // AA cannot handle updates because it indexes partition keys instead of fully qualified primary keys.
            index(key, newRow, memtable, opGroup, graphInserts);
            return;
        }

        if (indexesVectorCells())
        {
            // The rows passed here only hold the cells the write changed, and the old row those it removed: a vector
            // cell only in the old row was removed with nothing in its place, e.g. by a row deletion.
            Cell<?> cell = vectorCell(newRow);
            if (cell != null || vectorCell(oldRow) != null)
            {
                ByteBuffer vector = cell == null ? null : vectorOf(key, cell);
                ((VectorMemtableIndex) target).updateRowVector(key, newRow.clustering(), vector, memtable, opGroup, graphInserts);
            }
            return;
        }

        // Use 0 for nowInSecs to get the value(s) from the oldRow regardless of its liveness status. To get to this point,
        // C* has already determined this is the current represntation of the oldRow in the memtable, and that means
        // we need to add the newValue to the index and remove the oldValue from it, even if it has already expired via
        // TTL. The new values are read the same way, for the reason given in index().
        if (isNonFrozenCollection())
        {
            Iterator<ByteBuffer> oldValues = getValuesOf(oldRow, 0);
            Iterator<ByteBuffer> newValues = getValuesOf(newRow, 0);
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
               && !isNonFrozenCollection()
               && (column.kind == ColumnMetadata.Kind.REGULAR || column.kind == ColumnMetadata.Kind.STATIC);
    }

    private Cell<?> vectorCell(Row row)
    {
        // the cell of a static column is only in the static row
        return column.isStatic() == row.isStatic() ? row.getCell(column) : null;
    }

    // the vector the cell indexes its row under: none for a tombstone, an expired cell or an oversized vector, of which
    // the client is warned
    private ByteBuffer vectorOf(DecoratedKey key, Cell<?> cell)
    {
        if (!cell.isLive(FBUtilities.nowInSeconds()) || !cell.buffer().hasRemaining())
            return null;
        ByteBuffer vector = withoutOversizedVector(key, cell.buffer());
        if (vector == null)
            warnNotIndexed(VECTOR_NOT_INDEXED_WARNING);
        return vector;
    }

    /**
     * Removes the value(s) that the memtable no longer holds for a row: data that an update removed and replaced with
     * nothing (see {@link org.apache.cassandra.index.Index.Indexer#removeRowData}). The row may still exist. Unlike an
     * update, this doesn't count as a write of the memtable index.
     */
    public void removeRowData(DecoratedKey key, Row oldRow, Memtable memtable, OpOrder.Group opGroup)
    {
        MemtableIndex target = liveMemtables.get(memtable);
        if (target == null)
            return;

        // AA indexes partition keys, so it can't remove the value of a single row (as for updates)
        if (target.version().equals(Version.AA))
            return;

        // The removed data says nothing about the row's key: the row may keep other cells (a deletion older than some
        // of them, or a collection deletion), and the value of a primary key column never changes for a key, so an
        // entry left behind for a removed row is only a candidate that reading the row rejects.
        if (column.isPrimaryKeyColumn())
            return;

        if (indexesVectorCells())
        {
            if (vectorCell(oldRow) != null)
                ((VectorMemtableIndex) target).updateRowVector(key, oldRow.clustering(), null, memtable, opGroup, null);
            return;
        }

        // Use 0 for nowInSecs to get the value(s) of the removed row regardless of their liveness, as update() does
        if (isNonFrozenCollection())
        {
            Iterator<ByteBuffer> oldValues = getValuesOf(oldRow, 0);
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

    public MemtableIndex getPendingMemtableIndex(LifecycleNewTracker tracker)
    {
        return liveMemtables.keySet().stream()
                            .filter(m -> tracker.equals(m.getFlushTransaction()))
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
            || hasPartitionAwareIndex(memtables)
            || hasTruncatedTerms(memtables)
            || expression.hasUnindexedEmptyValue()
            || !canSubtractMatches(expression))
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
     * @return whether a memtable or SSTable index of this index maps terms to partitions rather than rows
     */
    public boolean hasPartitionAwareIndex()
    {
        if (hasPartitionAwareIndex(liveMemtables.values()))
            return true;
        for (SSTableIndex sstableIndex : getView().getIndexes())
        {
            if (!sstableIndex.indexFeatureSet().isRowAware())
                return true;
        }
        return false;
    }

    private static boolean hasPartitionAwareIndex(Collection<MemtableIndex> memtables)
    {
        for (MemtableIndex memtable : memtables)
        {
            if (!memtable.version().onDiskFormat().indexFeatureSet().isRowAware())
                return true;
        }
        return false;
    }

    private static boolean hasTruncatedTerms(Collection<MemtableIndex> memtables)
    {
        for (MemtableIndex memtable : memtables)
        {
            if (memtable instanceof TrieMemtableIndex && ((TrieMemtableIndex) memtable).hasTruncatedTerms())
                return true;
        }
        return false;
    }

    /**
     * Whether the rows an index matches with the negation of a non-equality expression can be subtracted from all its
     * rows. Not for collection element, key and entry indexes: their entries can be stale (expired by a TTL, shadowed
     * by a deletion in another SSTable, or overwritten elements the memtable index wasn't given) until compaction.
     */
    public static boolean canSubtractMatches(Expression expression)
    {
        return !expression.context.isNonFrozenCollection();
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
        if (expression.getOp().isNullPredicate() || expression.getOp() == Expression.Op.NOT_MATCH)
            return scanMemtable(keyRange, memtables);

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
                KeyRangeIterator memtableIterator = new MemtableKeyRangeIterator(memtable, memtableIndex.keyFactory(), keyRange, getDefinition().isStatic());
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
        Set<SSTableContext> invalid = viewManager.update(oldSSTables, newContexts, validate);
        failedMerges.removeIf(sstable -> !getView().containsSSTableIndex(sstable));
        return invalid;
    }

    public ColumnMetadata getDefinition()
    {
        return column;
    }

    public AbstractType<?> getValidator()
    {
        return validator;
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

    @Override
    public String temporaryFileName()
    {
        return getIndexName();
    }

    @Override
    public Set<IndexComponentType> perIndexComponentTypes(Version version)
    {
        return version.onDiskFormat().perIndexComponentTypes(this);
    }

    @Override
    public ByteOrder byteOrderFor(IndexComponentType component, Version version)
    {
        return version.onDiskFormat().byteOrderFor(component, this);
    }

    @Override
    public String getIndexName()
    {
        return this.config == null ? null : config.name;
    }

    @Nullable
    @Override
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
        return viewManager.getView().size() * version().onDiskFormat().openFilesPerIndex(this);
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
     * SSTable (see {@link org.apache.cassandra.index.sai.disk.format.IndexDescriptor}): not before the initial build of
     * an index added to an existing table is over, as those components may belong to a dropped index of the same name; the initial build replaces them. In
     * storage_compatibility_mode CASSANDRA_5, from when the components of a same-name index have been discarded, as
     * the components in that format are then this index's.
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
     * @return whether a compaction that copied terms from the sstable failed, so that others don't try
     */
    public boolean hasFailedMerge(Descriptor sstable)
    {
        return failedMerges.contains(sstable);
    }

    public void onMergeFailure(Descriptor sstable)
    {
        failedMerges.add(sstable);
    }

    public void onMergeFailure(Collection<SSTableReader> sstables)
    {
        for (SSTableReader sstable : sstables)
            failedMerges.add(sstable.descriptor);
    }

    public boolean hasPositions()
    {
        return indexWriterConfig.positions;
    }

    /**
     * @return whether the column is analyzed, meaning it uses an analyzer that isn't no-op.
     */
    public boolean isAnalyzed()
    {
        return isAnalyzed;
    }

    /**
     * @return whether this index holds the terms that its analyzer makes of the values of map entries, with their keys
     */
    public boolean isAnalyzedMapEntries()
    {
        return isAnalyzedMapEntries;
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
     * Whether this index supports the {@code LIKE} operators: prefix ({@code 'abc%'}), suffix ({@code '%abc'}),
     * contains ({@code '%abc%'}) and generic patterns with the {@code %} and {@code _} wildcards.
     * <p>
     * These are supported on the indexes of plain {@code text}/{@code ascii} columns without an analyzer, whose terms
     * are the values (see {@link #hasValuesAsTerms()}): the prefixes map to contiguous scans of the terms dictionary
     * and the other patterns to automaton intersections with it.
     * <p>
     * Collections are not supported, frozen (the term is the whole serialized collection) or not: {@code LIKE}
     * is a restriction on the value of a column. {@code CONTAINS LIKE} and {@code CONTAINS KEY LIKE} are those on the
     * elements and keys (see {@link #supportsElementQueries}).
     * <p>
     * Reversed (DESC clustering) string columns are supported: their terms are the raw, un-reversed value bytes.
     */
    public boolean supportsLikeQueries()
    {
        // a string type: the validators of frozen collections and of map entries are not
        return TypeUtil.isUTF8OrAscii(validator) && hasValuesAsTerms();
    }

    /**
     * Whether this index serves range restrictions on a literal column, in the unsigned byte order of its terms.
     */
    private boolean supportsLiteralRangeQueries()
    {
        return hasOrderedLiteralTerms() && hasValuesAsTerms();
    }

    private boolean hasOrderedLiteralTerms()
    {
        // a string or a boolean, whose raw bytes are in the order of the values: the serialized bytes of the frozen
        // collections, tuples and UDTs, and the composite terms of the map entries, are not
        return TypeUtil.isUTF8OrAscii(validator) || TypeUtil.isBoolean(validator);
    }

    /**
     * Whether this index serves the given condition on the elements of a non-frozen collection, or the keys of a map
     * (see {@link Operator#isContainsElement()}). Its terms must be those elements or keys, not analyzed, of a string
     * type for {@code LIKE} and in the order of the values for the ranges.
     */
    private boolean supportsElementQueries(Operator op)
    {
        IndexTarget.Type target = op.isContainsKeyElement() ? IndexTarget.Type.KEYS : IndexTarget.Type.VALUES;
        if (!isNonFrozenCollection() || indexType != target || isAnalyzed)
            return false;
        if (op.elementOperator().isLike())
            return TypeUtil.isUTF8OrAscii(validator);
        return (!TypeUtil.isLiteral(validator) && !isVector()) || hasOrderedLiteralTerms();
    }

    /**
     * Whether the analyzers of this index on map entries are valid, logging an error if they aren't. Earlier versions
     * ignored them, so an existing index can have invalid ones, which mustn't stop the node or its schema changes.
     */
    private boolean hasValidMapEntriesAnalyzers(IndexMetadata config)
    {
        try
        {
            AbstractAnalyzer.validateOptions(column.name.toString(), validator, config.options);
            return true;
        }
        catch (InvalidRequestException e)
        {
            logger.error("Index {}.{}.{} on the entries of map {} has an invalid analyzer and indexes the whole values " +
                         "of the entries. Drop it, and create it again with a valid analyzer or without one.",
                         keyspace, table, config.name, column.name, e);
            return false;
        }
    }

    /**
     * Whether an index with the given options on terms of the given type analyzes the values of map entries, if its
     * analyzers are valid.
     */
    public static boolean isAnalyzedMapEntries(AbstractType<?> validator, Map<String, String> options)
    {
        return AbstractAnalyzer.isAnalyzableMapEntry(validator) && AbstractAnalyzer.isAnalyzed(options);
    }

    /**
     * Whether the terms of this index are the values of the column, which the operators that match or order the
     * whole values ({@code LIKE} and the ranges on literal columns) need.
     * <p>
     * That excludes the indexes with an analyzer, tokenizing or not: the results of a query must not depend on the
     * indexes on the column, and an analyzer would make these operators match its terms (e.g. lowercased) instead of
     * the values. Only {@code =} matches the terms of an analyzer, for backwards compatibility (see
     * {@link org.apache.cassandra.index.sai.analyzer.AnalyzerEqOperatorSupport}).
     */
    private boolean hasValuesAsTerms()
    {
        // not the keys or values of a non-frozen collection, whose validator is the element type
        return !isNonFrozenCollection() && !isAnalyzed;
    }

    /**
     * Returns the term that orders the row of the given cell, or {@code null} if there is no cell or the index doesn't
     * hold its value, as the ordered scan of the index leaves out those rows too.
     */
    @Nullable
    public ByteBuffer sortKey(@Nullable Cell<?> cell)
    {
        ByteBuffer value = cell == null ? null : indexedValue(cell.buffer());
        return value == null || !TypeUtil.indexesValue(value, validator) ? null : sortKey(value);
    }

    /**
     * @param value of the column
     * @return the value of the {@link #validator} that is indexed for it, or {@code null} for a text that isn't a place
     */
    @Nullable
    public ByteBuffer indexedValue(ByteBuffer value)
    {
        return hasPlacesAsText ? GeoText.toPoint(value) : value;
    }

    /** The term used to order a live cell or compare it to a key read from the index. */
    public ByteBuffer sortKey(ByteBuffer value)
    {
        if (sortKeyNormalizer == null)
            return value;

        return validator.fromString(sortKeyNormalizer.normalize(validator.getString(value)));
    }

    /** Whether a scalar {@code ORDER BY} can sort by a column of the given type. */
    public static boolean supportsOrdering(AbstractType<?> type)
    {
        type = type.unwrap();
        return StorageAttachedIndex.SUPPORTED_TYPES.contains(type.asCQL3Type()) // The terms of the other types don't sort in
                                                                                // the type's order, or differ from the value
               && !(type instanceof InetAddressType  // Possible, but need to add decoding logic based on
                                                     // SAI's TypeUtil.encode method.
                    || type instanceof DecimalType   // Currently truncates to 24 bytes
                    || type instanceof IntegerType); // Currently truncates to 20 bytes
    }

    public boolean supports(Operator op)
    {
        if (op.isNegatedPattern())
            return !column.isPrimaryKeyColumn() && supports(op.withoutNegation());

        // Geometric types are indexed by numbers that only the geo functions can use
        if (op == Operator.GEO_ORDER)
            return TypeUtil.isPoint(validator) && column.isRegular();
        if (TypeUtil.isGeo(validator) || op == Operator.GEO)
            return TypeUtil.isGeo(validator) && op == Operator.GEO;

        if (op.isTokenPattern())
            return isAnalyzed && TypeUtil.isUTF8OrAscii(column.type) && !column.isPrimaryKeyColumn();
        if (op.isNormalized())
            return isAnalyzed && TypeUtil.isUTF8OrAscii(column.type) && !column.isPrimaryKeyColumn()
                   && !config.options.containsKey(LuceneAnalyzer.INDEX_ANALYZER)
                   && (!op.isOrderBy() || column.isRegular());
        if (op.isNullPredicate())
            return !column.isPrimaryKeyColumn();
        if (op == Operator.NOT_ANALYZER_MATCHES)
            return isAnalyzed && !isCollection() && !column.isPrimaryKeyColumn();
        if (op.isLike() || op == Operator.REGEX || op == Operator.FUZZY)
            return supportsLikeQueries();
        if (op.isContainsElement())
            return supportsElementQueries(op);
        // Analyzed columns store the indexed result, so we are unable to compute raw equality.
        // On a collection, ANALYZER_MATCHES is only a restriction of map entries.
        if (op == Operator.ANALYZER_MATCHES) return isNonFrozenCollection() ? isAnalyzedMapEntries : isAnalyzed;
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
                   && supportsOrdering(column.type);

        Expression.Op operator = Expression.Op.valueOf(op);
        if (isNonFrozenCollection())
        {
            if (indexType == IndexTarget.Type.KEYS)
                return operator == Expression.Op.CONTAINS_KEY
                       || operator == Expression.Op.NOT_CONTAINS_KEY;
            if (indexType == IndexTarget.Type.VALUES)
                return operator == Expression.Op.CONTAINS_VALUE
                       || operator == Expression.Op.NOT_CONTAINS_VALUE;
            // the terms of analyzed entries don't tell the values that differ from another, nor their order
            if (isAnalyzedMapEntries)
                return operator == Expression.Op.EQ;
            return indexType == IndexTarget.Type.KEYS_AND_VALUES &&
                   (operator == Expression.Op.EQ || operator == Expression.Op.NOT_EQ || operator == Expression.Op.RANGE);
        }
        if (indexType == IndexTarget.Type.FULL)
            return operator == Expression.Op.EQ;
        AbstractType<?> validator = getValidator();
        if (operator == Expression.Op.IN)
            return true;
        if (operator == Expression.Op.RANGE)
            return !TypeUtil.isLiteral(validator) || supportsLiteralRangeQueries();
        // NOT_EQ is the union of the two scans of the terms before and after the excluded one (see
        // QueryController#buildInequalityPlan), in any order of the terms: it only needs the terms to be the values,
        // which the terms of an analyzer are not. Blob indexes only serve equality.
        if (operator == Expression.Op.NOT_EQ)
            return !isAnalyzed && !TypeUtil.isBytes(validator);
        return operator != null;
    }

    @Nullable
    public ByteBuffer primaryKeyValue(PrimaryKey pk)
    {
        switch (column.kind)
        {
            case PARTITION_KEY:
                return partitionKeyType instanceof CompositeType
                       ? CompositeType.extractComponent(pk.partitionKey().getKey(), column.position())
                       : pk.partitionKey().getKey();
            case CLUSTERING:
                return pk.isStaticRow() || pk.clustering() == null ? null : pk.clustering().bufferAt(column.position());
            default:
                return null;
        }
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
                return cell == null || !cell.isLive(nowInSecs) ? null : indexedValue(cell.buffer());

            default:
                return null;
        }
    }

    /**
     * Whether this context evaluates expressions on the keys or values of a frozen collection, which only an unindexed
     * context does (see {@link org.apache.cassandra.index.sai.plan.QueryController#determineIndexTargetType}).
     */
    public boolean isFrozenCollectionElements()
    {
        return TypeUtil.isFrozenCollection(column.type)
               && (indexType == IndexTarget.Type.KEYS || indexType == IndexTarget.Type.VALUES);
    }

    /**
     * @return the keys or values of the frozen collection of the row, see {@link #isFrozenCollectionElements()}
     */
    public Iterator<ByteBuffer> getFrozenCollectionElementsOf(DecoratedKey key, Row row, long nowInSecs)
    {
        ByteBuffer value = getValueOf(key, row, nowInSecs);
        return value == null ? null : TypeUtil.frozenCollectionIterator(column.type, value, indexType);
    }

    public Iterator<ByteBuffer> getValuesOf(Row row, long nowInSecs)
    {
        if (row == null)
            return null;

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
        noSpamLogger.warn(logMessage(MAP_ENTRY_OVERSIZE_LOG_MESSAGE), getColumnName(), describeOversizedMapEntry(cell));
    }

    /**
     * Describes what is too large in the given map entry for this entries index: e.g. "its key is 65536 bytes, more
     * than the 65534 bytes an entry key can hold". The sizes are those the index holds (see
     * {@link TypeUtil#mapEntryKeySize}).
     */
    private String describeOversizedMapEntry(Cell<?> cell)
    {
        List<String> parts = new ArrayList<>(2);
        int keySize = TypeUtil.mapEntryKeySize(cell, validator);
        if (keySize > TypeUtil.MAX_MAP_ENTRY_KEY_SIZE)
            parts.add(String.format("its key is %d bytes, more than the %d bytes an entry key can hold",
                                    keySize, TypeUtil.MAX_MAP_ENTRY_KEY_SIZE));
        int valueSize = TypeUtil.mapEntryValueSize(cell, validator);
        if (valueSize > TypeUtil.MAX_MAP_ENTRY_VALUE_SIZE)
            parts.add(String.format("its value is %d bytes, more than the %d bytes an entry value can hold",
                                    valueSize, TypeUtil.MAX_MAP_ENTRY_VALUE_SIZE));
        return String.join(", and ", parts);
    }

    /**
     * Rejects a write of a map entry that an entries index can't hold: its key over
     * {@link TypeUtil#MAX_MAP_ENTRY_KEY_SIZE} or its value over {@link TypeUtil#MAX_MAP_ENTRY_VALUE_SIZE} bytes in
     * canonical form (see {@link TypeUtil#isIndexableMapEntry}). Not a size limit a guardrail or property can change.
     *
     * @param row a row of a client mutation, possibly the static row, or {@code null}
     */
    public void validateIndexableMapEntries(@Nullable Row row)
    {
        if (row == null || indexType != IndexTarget.Type.KEYS_AND_VALUES || !isNonFrozenCollection())
            return;

        ComplexColumnData data = row.getComplexColumnData(column);
        if (data == null)
            return;

        for (Cell<?> cell : data)
        {
            if (!cell.isTombstone() && !TypeUtil.isIndexableMapEntry(cell, validator))
                throw new InvalidRequestException(String.format(MAP_ENTRY_OVERSIZE_ERROR_MESSAGE,
                                                                column.name,
                                                                getIndexName(),
                                                                describeOversizedMapEntry(cell)));
        }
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
        validateIndexableMapEntries(row);

        // Validate the size of the inserted term. Those of a line or polygon have 8 bytes, however large it is.
        if (TypeUtil.isLineOrPolygon(getValidator()))
            validateShape(key, row);
        else if (validateMaxTermSize == null)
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

        if (TypeUtil.isPoint(getValidator()))
        {
            ByteBuffer value = getValueOf(key, row, FBUtilities.nowInSeconds());
            if (value != null && value.hasRemaining() && !TypeUtil.indexesValue(value, getValidator()))
                throw new InvalidRequestException(String.format(INVALID_PLACE_MESSAGE, getColumnName(), getIndexName(),
                                                                GeoUtils.longitude(value), GeoUtils.latitude(value)));
        }
    }

    private void validateShape(DecoratedKey key, Row row)
    {
        ByteBuffer value = getValueOf(key, row, FBUtilities.nowInSeconds());
        // an empty one is only left out of the index
        if (value != null && value.hasRemaining() && !GeoShape.parse(value).isValid())
            throw new InvalidRequestException(String.format(INVALID_SHAPE_MESSAGE, getColumnName(), getIndexName()));
    }

    public void validate(RowFilter rowFilter)
    {
        // Only iterate over the top level expressions because that is where the ANN and BM25 expressions are located.
        for (RowFilter.Expression expression : rowFilter.root.expressions())
        {
            boolean isMultiBm25 = expression instanceof RowFilter.MultiColumnBm25Expression;
            if (expression.column().compareTo(column) != 0
                && (!isMultiBm25 || !((RowFilter.MultiColumnBm25Expression) expression).columns().contains(column)))
                continue;

            Operator operator = expression.operator();

            // We cannot use indexes for both filtering and sorting, it's either sort-then-filter or filter-then-sort.
            // We should reject index hints asking to include indexes for both sorting and filtering.
            if (operator.isOrderBy()
                && rowFilter.indexHints.includes(config.name)
                && rowFilter.indexHints.included.size() > 1)
            {
                Set<IndexMetadata> normalizing = Orderer.normalizingIndexes(cfs.indexManager, expression, rowFilter.indexHints);
                for (IndexMetadata included : rowFilter.indexHints.included)
                {
                    if (!included.name.equals(config.name) && !normalizing.contains(included))
                        throw new InvalidRequestException(MULTIPLE_HINTS_WITH_ORDER_BY_ERROR_MESSAGE);
                }
            }

            switch (operator)
            {
                case ANN:
                    float[] value = TypeUtil.decomposeVector(getValidator(), expression.getIndexValue());
                    VectorValidation.validateIndexable(value, vectorSimilarityFunction);
                    return;
                case BM25:
                    Version required = Orderer.minimumBM25Version(rowFilter.bm25Options, isMultiBm25);
                    if (version().onOrAfter(required))
                        return;
                    throw new InvalidRequestException(QueryController.bm25VersionMessage(getIndexName(), required));
                default:
                    return;
            }
        }
    }

    /**
     * Refuses an equality, IN, {@code <=}, CONTAINS or CONTAINS KEY on an empty value that the index doesn't index (see
     * {@link Expression#hasUnindexedEmptyValue()}): the index would find none of the rows holding it, which filtering
     * returns.
     */
    public void validateEmptyValues(RowFilter.FilterElement element)
    {
        if (!TypeUtil.skipsEmptyValue(getValidator()))
            return;

        for (RowFilter.Expression expression : element.expressions())
        {
            if (!expression.isUserDefined()
                && expression.column().compareTo(column) == 0
                && supports(expression.operator())
                && hasEmptyValue(expression))
                throw new InvalidRequestException(String.format(UNINDEXED_EMPTY_VALUE_ERROR_MESSAGE, getIndexName(), column.name, ColumnIdentifier.maybeQuote(getIndexName())));
        }
        for (RowFilter.FilterElement child : element.children())
            validateEmptyValues(child);
    }

    private static boolean hasEmptyValue(RowFilter.Expression expression)
    {
        ByteBuffer value = expression.getIndexValue();
        switch (expression.operator())
        {
            case EQ:
            case LTE:
            case CONTAINS:
            case CONTAINS_KEY:
            case CONTAINS_LTE:
            case CONTAINS_KEY_LTE:
                return !value.hasRemaining();
            case IN:
                // as in Operation#buildExpression
                int size = ListSerializer.readCollectionSize(value, ByteBufferAccessor.instance);
                int offset = ListSerializer.sizeOfCollectionSize();
                for (int i = 0; i < size; i++)
                {
                    ByteBuffer element = ListSerializer.readValue(value, ByteBufferAccessor.instance, offset);
                    if (element != null && !element.hasRemaining())
                        return true;
                    offset += ListSerializer.sizeOfValue(element, ByteBufferAccessor.instance);
                }
                return false;
            default:
                return false;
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
            // A full rebuild of another index can delete the per-SSTable components at any time
            boolean perSSTableComplete = perSSTableComponents.isComplete();
            boolean perIndexComplete = perIndexComponents.isComplete();
            if (!perSSTableComplete && perIndexComplete)
            {
                logger.warn(logMessage("The per-SSTable index components of {} are gone, so the index can't serve this SSTable. " +
                                       "It is non-queryable until it is rebuilt or the node is restarted."), context.descriptor());
                invalid.add(context);
                return;
            }

            if (!perSSTableComplete || !perIndexComplete)
            {
                logger.debug(logMessage("An on-disk index build for SSTable {} has not completed (per-index components={})."), context.descriptor(), perIndexComponents.all());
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
                // index is rebuilt for this SSTable. That includes Apache Cassandra's components, and segments whose row
                // IDs aren't in the per-SSTable components (see SegmentMetadata). Other failures say nothing about the
                // components, so they only leave the SSTable out of the view, and the initial build fails (see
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
     * @return the live sstables that the index lacks. One that was just added can be among them for a moment
     */
    public List<SSTableReader> sstablesWithoutIndex()
    {
        // before the view, which then has what was flushed meanwhile
        Set<SSTableReader> live = cfs.getLiveSSTables();
        return sstablesWithoutIndex(live, getView());
    }

    List<SSTableReader> sstablesWithoutIndex(Set<SSTableReader> live, View view)
    {
        List<SSTableReader> without = new ArrayList<>();
        // the view has nothing then
        if (dropped)
            return without;
        for (SSTableReader sstable : live)
        {
            if (sstable.openReason != SSTableReader.OpenReason.EARLY && !view.containsSSTableIndex(sstable.descriptor) && !sstable.isMarkedCompacted())
                without.add(sstable);
        }
        return without;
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
        IndexFeatureSet.Accumulator accumulator = new IndexFeatureSet.Accumulator(version());
        liveMemtables.values().forEach(memtableIndex -> accumulator.accumulate(memtableIndex.version().onDiskFormat().indexFeatureSet()));
        getView().getIndexes().stream().map(SSTableIndex::indexFeatureSet).forEach(set -> accumulator.accumulate(set));
        return accumulator.complete();
    }
}
