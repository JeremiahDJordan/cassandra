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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;

import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.CassandraWriteContext;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.exceptions.CassandraException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.SecondaryIndexBuilder;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.DocumentSource;
import org.apache.cassandra.index.json.FilteredKeys;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowDocument;
import org.apache.cassandra.index.json.SortedEntries;
import org.apache.cassandra.index.json.UnorderedSearch;
import org.apache.cassandra.index.json.model.ColumnValues;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.query.ArrayWays;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.search.ExpensiveSearch;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.json.search.SearchCounts;
import org.apache.cassandra.index.json.text.ChosenWords;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.RepeatableWork;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.index.sai.AttachedIndex;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.index.sai.disk.json.KeyedRows;
import org.apache.cassandra.index.sai.disk.json.PreparedDocument;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.plan.KeyFilter;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.concurrent.OpOrder;

/**
 * An index of all paths of the JSON documents in a column, or of the rows of a table as documents, with a segment beside each sstable and one in memory for each memtable. A
 * query can sort on any path.
 */
public class JsonIndex extends AbstractJsonIndex implements AttachedIndex, KeyFilter.Source
{
    /** The compression of the keys, a JSON object with the options that the compression of a table has. */
    public static final String COMPRESSION_OPTION = "compression";

    /** A lookup reads one chunk, so it is smaller than that of a table. */
    private static final int DEFAULT_CHUNK_LENGTH_IN_KB = 4;
    /** A lookup uncompresses all of a chunk. */
    private static final int MAX_CHUNK_LENGTH_IN_KB = 32;
    /** Of the size of a chunk; one that saves less is stored as it is. */
    private static final double MIN_SAVING = 0.125;

    @Nullable
    private final CompressionParams compression;
    private final JsonIndexGroup group;
    private final Index.Group.Key groupKey = new Index.Group.Key(this);
    private boolean isAddedToExistingTable;

    public JsonIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
    {
        super(baseCfs, metadata);
        this.compression = compression(metadata.options);
        this.group = new JsonIndexGroup(baseCfs, this);
    }

    /**
     * @return whether the index has the rows of the table as documents. Its segments keep the values of a column that is dropped
     */
    public static boolean isOfRows(IndexMetadata index)
    {
        return JsonIndex.class.getName().equals(index.getIndexClassName()) && index.options.get(IndexTarget.TARGET_OPTION_NAME).isEmpty();
    }

    public static Map<String, String> validateOptions(Map<String, String> options, TableMetadata table)
    {
        if (!(table.partitioner instanceof Murmur3Partitioner))
            throw new InvalidRequestException("A JSON index needs the Murmur3Partitioner");
        compression(options);
        Map<String, String> unknown = AbstractJsonIndex.validateOptions(options, table);
        unknown.remove(COMPRESSION_OPTION);
        return unknown;
    }

    @Nullable
    private static CompressionParams compression(Map<String, String> options)
    {
        String option = options.get(COMPRESSION_OPTION);
        if (option == null)
            return null;

        Map<String, String> ofTable = compressionOfTable(option);
        if (!ofTable.isEmpty() && CompressionParams.isEnabled(ofTable))
        {
            if (CompressionParams.isEncrypting(ofTable))
                throw new InvalidRequestException("The compression of a JSON index can't encrypt, as the index has keys that aren't compressed");
            ofTable.putIfAbsent(CompressionParams.CHUNK_LENGTH_IN_KB, Integer.toString(DEFAULT_CHUNK_LENGTH_IN_KB));
            ofTable.putIfAbsent(CompressionParams.MIN_COMPRESS_RATIO, Double.toString(1 / (1 - MIN_SAVING)));
        }
        CompressionParams compression = CompressionParams.fromMap(ofTable);
        if (!compression.isEnabled())
            return null;
        if (compression.chunkLength() > MAX_CHUNK_LENGTH_IN_KB * 1024)
            throw new InvalidRequestException(CompressionParams.CHUNK_LENGTH_IN_KB + " of a JSON index can't be greater than " + MAX_CHUNK_LENGTH_IN_KB);
        return compression;
    }

    private static Map<String, String> compressionOfTable(String option)
    {
        Map<String, String> ofTable = new HashMap<>();
        try
        {
            Map<String, Object> json = JsonUtils.fromJsonMap(option);
            if (json != null && !json.containsValue(null))
            {
                for (Map.Entry<String, Object> entry : json.entrySet())
                    ofTable.put(entry.getKey(), entry.getValue().toString());
                return ofTable;
            }
        }
        catch (MarshalException e)
        {
            // the same as null
        }
        throw new InvalidRequestException("The option " + COMPRESSION_OPTION + " isn't a JSON object with values: " + option);
    }

    /**
     * @return the compression of the segments of a flush or a compaction, {@code null} for none; as for tables, a flush can take a faster one
     */
    @Nullable
    CompressionParams compression(boolean isFlush)
    {
        if (compression == null)
            return null;
        String keyspace = baseCfs.metadata().keyspace;
        CompressionParams chosen = isFlush ? compression.forFlush(keyspace) : compression.forCompaction(keyspace);
        return chosen.isEnabled() ? chosen.withChunksOf(compression) : null;
    }

    /**
     * @return the paths with keys for patterns, in the form of {@link org.apache.cassandra.index.json.model.EscapedPaths}
     */
    Set<String> patternPaths()
    {
        return setOfPatternPaths;
    }

    DocumentSource documents()
    {
        return documents;
    }

    /**
     * @return how two documents of a row in different segments are compared
     */
    VersionRule versionRule()
    {
        return documents.areMerged() ? VersionRule::parts : VersionRule::documents;
    }

    /**
     * @return whether several writes can each have some of the words that a document is searched for
     */
    boolean isDivisible(TextQuery search)
    {
        for (int i = 0; i < search.pathCount(); i++)
        {
            if (documents.isDivisible(EscapedPaths.split(textPaths().path(search.path(i)))))
                return true;
        }
        return search.pathCount() > 1 && documents.areMerged();
    }

    /**
     * @return the path of the first value of a sort, if one write has it as a whole and a search finds the row by it, {@code null} for others
     */
    @Nullable
    String pathOfPlace(SortOrder sort)
    {
        if (!documents.areMerged() || !sort.isByPath() || documents.isDivisible(EscapedPaths.split(sort.path())))
            return null;
        return sort.path();
    }

    /**
     * @return the columns with the texts of the search, {@code null} if all texts of a row are in one document
     */
    @Nullable
    List<String> columnsOfTexts(TextQuery search)
    {
        boolean isDivisible = isDivisible(search);
        for (int i = 0; i < search.pathCount() && !isDivisible; i++)
        {
            List<String> path = EscapedPaths.split(textPaths().path(search.path(i)));
            // the length of the text is that of all members
            isDivisible = TextPaths.isOfMembers(path) && documents.isDivisible(path.subList(0, 1));
        }
        if (!isDivisible)
            return null;
        List<String> columns = new ArrayList<>();
        for (int i = 0; i < search.pathCount(); i++)
        {
            String column = EscapedPaths.join(EscapedPaths.split(textPaths().path(search.path(i))).subList(0, 1));
            if (!columns.contains(column))
                columns.add(column);
        }
        return columns;
    }

    /**
     * @return the columns with the place of a row in an order, without those of the key
     */
    Set<String> columnsOfPlace(SortOrder sort, JsonIndexView view)
    {
        Set<String> columns = new LinkedHashSet<>();
        // the paths of other documents don't begin with a column
        if (!documents.areMerged())
            return columns;
        for (SortOrder.Field field : sort.isByPath() ? sort.fields() : List.<SortOrder.Field>of())
            columns.add(EscapedPaths.join(EscapedPaths.split(field.path).subList(0, 1)));
        for (int i = 0; sort.search() != null && i < sort.search().pathCount(); i++)
            columns.add(EscapedPaths.join(EscapedPaths.split(textPaths().path(sort.search().path(i))).subList(0, 1)));
        columns.removeIf(view::isKeyColumn);
        return columns;
    }

    /**
     * @return the columns with the values that give the place of a row in an order if several parts of it can each have some of them, otherwise {@code null}
     */
    @Nullable
    List<String> columnsInParts(SortOrder sort)
    {
        if (!documents.areMerged())
            return null;
        if (sort.search() != null)
            return columnsOfTexts(sort.search());
        List<String> columns = new ArrayList<>();
        boolean isDivisible = false;
        int values = 0;
        for (SortOrder.Field field : sort.isByPath() ? sort.fields() : List.<SortOrder.Field>of())
        {
            List<String> segments = EscapedPaths.split(field.path);
            // each part has the key
            if (isKeyColumn(segments.get(0)))
                continue;
            values++;
            String column = EscapedPaths.join(segments.subList(0, 1));
            if (!columns.contains(column))
                columns.add(column);
            isDivisible |= documents.isDivisible(segments);
        }
        return isDivisible || values > 1 ? columns : null;
    }

    private boolean isKeyColumn(String name)
    {
        return baseCfs.metadata().getColumn(ColumnIdentifier.getInterned(name, true)).isPrimaryKeyColumn();
    }

    /**
     * @return {@code null} if only the key gives the place of a row
     */
    @Nullable
    private WholeRows.Place placeOf(SortOrder sort, JsonIndexView view, SearchLimit work)
    {
        List<String> inParts = columnsInParts(sort);
        if (inParts != null)
            inParts.removeIf(view::isKeyColumn);
        if (sort.search() != null)
        {
            TextQuery words = sort.search().ofAnyWord();
            List<String> columns = new ArrayList<>(columnsOfPlace(sort, view));
            if (columns.isEmpty())
                return null;
            SegmentCondition hasAnyWord = words == null ? null : SegmentCondition.text(words, work);
            boolean isAllNeeded = words != null && sort.search().isAll() && sort.search().isOfWordsAlone();
            return new WholeRows.Place(columns, inParts, true, hasAnyWord, isAllNeeded ? FilterConditions.words(sort.search(), this, work) : null);
        }
        // a search by the first value finds the others
        boolean isByFirst = inParts != null && pathOfPlace(sort) != null;
        List<String> paths = new ArrayList<>();
        for (SortOrder.Field field : sort.isByPath() ? sort.fields() : List.<SortOrder.Field>of())
        {
            boolean isKey = isKeyColumn(EscapedPaths.split(field.path).get(0));
            if (!isKey)
                paths.add(field.path);
            if (isByFirst && !isKey)
                break;
        }
        return paths.isEmpty() ? null : new WholeRows.Place(paths, inParts, !isByFirst, null, null);
    }

    /**
     * @param sort {@code null} for a search in no order
     * @return the conditions of a search in the segments, with the divided rows of the view if there are some
     */
    FilterConditions conditions(Filter filter, JsonIndexView view, @Nullable SortOrder sort, long nowInSec, SearchLimit work) throws IOException
    {
        filter = withWays(filter, view, work);
        FilterConditions conditions = new FilterConditions(filter, setOfPatternPaths, documents.areMerged() ? this : null, work);
        boolean canBeExpired = documents.areMerged() && view.canHaveExpired(nowInSec);
        if (canBeExpired)
            conditions.conditions.replaceAll(condition -> condition.orExpired(textPaths(), nowInSec, work));
        if (view.dividedRows() != null)
        {
            WholeRows.Place place = sort == null ? null : placeOf(sort, view, work);
            Collection<String> columns = sort == null ? Collections.emptyList() : columnsOfPlace(sort, view);
            DividedRows divided = new DividedRows(view, conditions.conditions, columns, place, canBeExpired ? nowInSec : DividedRows.NOTHING_EXPIRES, work);
            conditions.addDividedRows(divided, sort == null ? null : pathOfPlace(sort), place != null);
        }
        conditions.use();
        return conditions;
    }

    /**
     * @param view {@code null} for the filter of rows, whose columns tell the ways
     * @return the filter with only those of its ways through arrays that the documents of the view have
     */
    Filter withWays(Filter filter, @Nullable JsonIndexView view, SearchLimit work)
    {
        if (!documents.areMerged())
        {
            return ArrayWays.of(filter, new ArrayWays.Kinds()
            {
                @Override
                public boolean hasArray(List<String> segments)
                {
                    return view.hasContainer(segments, JsonValue.Kind.ARRAY, work);
                }

                @Override
                public boolean hasObject(List<String> segments)
                {
                    return view.hasContainer(segments, JsonValue.Kind.OBJECT, work);
                }
            });
        }
        return ArrayWays.of(filter, new ArrayWays.Kinds()
        {
            @Override
            public boolean hasArray(List<String> segments)
            {
                return ColumnValues.isArray(baseCfs.metadata().getColumn(ByteBufferUtil.bytes(segments.get(0))).type, segments);
            }

            @Override
            public boolean hasObject(List<String> segments)
            {
                return !hasArray(segments);
            }
        });
    }

    @Override
    public void register(IndexRegistry registry)
    {
        registry.registerIndex(this, groupKey, () -> group);
    }

    @Override
    public void unregister(IndexRegistry registry)
    {
        registry.unregisterIndex(this, groupKey);
    }

    @Override
    public boolean shouldSkipInitialization()
    {
        // the memtable has to be flushed in any case, see JsonIndexGroup#buildInitially
        return false;
    }

    @Override
    public void onAddedToExistingTable()
    {
        isAddedToExistingTable = true;
        group.segments.discardAll();
    }

    private static Callable<?> task(Runnable action)
    {
        return () -> {
            action.run();
            return null;
        };
    }

    @Override
    public Callable<?> getInitializationTask()
    {
        // before gossip starts, so that no other node asks this one for an index that it hasn't opened yet
        if (StorageService.instance.isStarting() && !isAddedToExistingTable && group.openAtStart())
            return task(() -> {});
        return task(() -> {
            group.buildInitially();
            if (group.areMerged())
                group.compareNow(steps -> {});
        });
    }

    @Override
    public Callable<?> getBlockingFlushTask()
    {
        return null;
    }

    @Override
    public Callable<?> getInvalidateTask()
    {
        return task(() -> {
            group.close();
            group.segments.deleteAll();
        });
    }

    @Override
    public Callable<?> getUnloadTask()
    {
        return task(group::close);
    }

    @Override
    public Callable<?> getTruncateTask(long truncatedAt)
    {
        return task(group::onTruncate);
    }

    @Override
    public boolean shouldBuildBlocking()
    {
        return true;
    }

    @Override
    public boolean isSSTableAttached()
    {
        return true;
    }

    @Override
    public boolean notifyIndexerAboutRowsInFullyExpiredSSTables()
    {
        // the segment of an sstable goes with it
        return false;
    }

    @Override
    public IndexBuildingSupport getBuildTaskSupport()
    {
        return new IndexBuildingSupport()
        {
            @Override
            public SecondaryIndexBuilder getIndexBuildTask(ColumnFamilyStore cfs, Set<Index> indexes, Collection<SSTableReader> sstables, boolean isFullRebuild)
            {
                return group.builder(sstables, isFullRebuild);
            }

            @Override
            public List<SecondaryIndexBuilder> getParallelIndexBuildTasks(ColumnFamilyStore cfs, Set<Index> indexes, Collection<SSTableReader> sstables, boolean isFullRebuild)
            {
                return group.builders(sstables, isFullRebuild, false);
            }
        };
    }

    @Override
    public void onSearchEnd(SearchCounts search)
    {
        Tracing.trace("Searched {} SSTables, read {} rows and found {} that match", search.sstables, search.rowsRead, search.rowsFound);
        group.onSearchEnd(search);
    }

    @Override
    public void onRowsFetched(long rows)
    {
        JsonQueryMetrics metrics = group.queryMetrics;
        if (metrics != null)
            metrics.totalRowsFetched.inc(rows);
    }

    @Override
    public String columnName()
    {
        return documents.name();
    }

    @Override
    @Nullable
    public Boolean isString()
    {
        return null;
    }

    /**
     * @return the option for all paths, and after it those of single paths
     */
    @Override
    @Nullable
    public String analyzer()
    {
        Map<String, String> options = getIndexMetadata().options;
        List<String> analyzers = new ArrayList<>();
        for (Map.Entry<String, String> option : new TreeMap<>(options).entrySet())
        {
            if (option.getKey().startsWith(LuceneAnalyzer.INDEX_ANALYZER + '.'))
                analyzers.add(option.getKey().substring(LuceneAnalyzer.INDEX_ANALYZER.length() + 1) + ": " + option.getValue());
        }
        String ofAllPaths = options.get(LuceneAnalyzer.INDEX_ANALYZER);
        if (ofAllPaths != null)
            analyzers.add(0, ofAllPaths);
        return analyzers.isEmpty() ? null : String.join(", ", analyzers);
    }

    @Override
    @Nullable
    public Long sharedDiskSize()
    {
        return null;
    }

    @Override
    public boolean isBuildingInBackground()
    {
        return group.isBuildingInBackground();
    }

    @Override
    public List<SSTableState> sstables()
    {
        return group.segments.states();
    }

    @Override
    public Optional<ColumnFamilyStore> getBackingTable()
    {
        return Optional.empty();
    }

    @Override
    public long getEstimatedResultRows()
    {
        // only a query that names this index uses it
        return Long.MAX_VALUE;
    }

    @Override
    @Nullable
    public Indexer indexerFor(DecoratedKey key,
                              RegularAndStaticColumns columns,
                              long nowInSec,
                              WriteContext context,
                              IndexTransaction.Type transactionType,
                              Memtable memtable)
    {
        return indexerFor(key, columns, null, context, transactionType, memtable);
    }

    /**
     * Doesn't need the lock of a memtable.
     *
     * @return what the documents of an update have, without those that the memtable has a newer one of. {@code null} if there are none
     */
    @Nullable
    PreparedRow prepare(PartitionUpdate update, Memtable memtable)
    {
        PreparedRow first = null;
        PreparedRow last = null;
        // what comes after so many bytes is prepared one by one, with the lock
        long bytesLeft = DatabaseDescriptor.getMaxMutationSize();
        for (Row row : update.rows())
        {
            RowDocument document = documents.documentOf(update.partitionKey(), row);
            if (document == null || document.isDeletion())
                continue;
            if (documents.areMerged() ? isInMemtable(memtable, update.partitionKey(), row.clustering()) : hasNewer(memtable, update.partitionKey(), row.clustering(), document.timestamp()))
                continue;
            PreparedRow prepared = prepare(row.clustering(), document);
            if (first == null)
                first = prepared;
            else
                last.next = prepared;
            last = prepared;
            bytesLeft -= prepared.document.bytes();
            if (bytesLeft < 0)
                break;
        }
        return first;
    }

    /**
     * The row of an update isn't the one that is indexed then.
     */
    private boolean isInMemtable(Memtable memtable, DecoratedKey key, Clustering<?> clustering)
    {
        MemtableDocuments ofMemtable = group.existingDocuments(memtable);
        return ofMemtable != null && ofMemtable.shard(key).hasDocument(RowKey.of(key, clustering, baseCfs.metadata().comparator));
    }

    private boolean hasNewer(Memtable memtable, DecoratedKey key, Clustering<?> clustering, long timestamp)
    {
        // another write can replace the cell, and its memory is used again when no read is left that can see it
        try (OpOrder.Group reading = baseCfs.readOrdering.start())
        {
            return documents.timestampIn(memtable, key, clustering) > timestamp;
        }
    }

    /**
     * A row of an update with what its document has. The next ones come in the order of the clusterings, as the memtable takes them.
     */
    static final class PreparedRow
    {
        static final PreparedRow DELETION = new PreparedRow(Clustering.EMPTY, new PreparedDocument(null, Set.of(), null), KeyedRows.DELETION, null);

        private final Clustering<?> clustering;
        final PreparedDocument document;
        final long hash;
        @Nullable
        private final RowDocument prepared;
        @Nullable
        private PreparedRow next;

        private PreparedRow(Clustering<?> clustering, PreparedDocument document, long hash, @Nullable RowDocument prepared)
        {
            this.prepared = prepared;
            this.clustering = clustering;
            this.document = document;
            this.hash = hash;
        }
    }

    private PreparedRow prepare(Clustering<?> clustering, RowDocument document)
    {
        PreparedDocument prepared = document.prepare(patternPaths(), textPaths());
        if (prepared.hasLongWord())
        {
            String warning = String.format(IndexContext.TERM_NOT_INDEXED_WARNING, documents.name(), baseCfs.getKeyspaceName(), getIndexMetadata().name);
            ClientWarn.instance.warn(warning, warning);
        }
        return new PreparedRow(clustering, prepared, SegmentSource.hash(document), document);
    }

    /**
     * @param firstPrepared of the update, or {@code null} if it wasn't prepared or has no document
     */
    @Nullable
    Indexer indexerFor(DecoratedKey key,
                       RegularAndStaticColumns columns,
                       @Nullable PreparedRow firstPrepared,
                       WriteContext context,
                       IndexTransaction.Type transactionType,
                       Memtable memtable)
    {
        // the deletion of a partition has no columns
        if (transactionType != IndexTransaction.Type.UPDATE || memtable == null || !columns.isEmpty() && !documents.isIn(columns))
            return null;

        MemtableDocuments ofMemtable = group.documents(memtable);
        MemtableDocuments.Shard shard = ofMemtable.shard(key);
        ClusteringComparator comparator = baseCfs.metadata().comparator;
        OpOrder.Group write = CassandraWriteContext.fromContext(context).getGroup();
        return new Indexer()
        {
            private final boolean areMerged = documents.areMerged();
            private boolean isStarted;
            private boolean needsFlush;
            private boolean hasFailed;
            private DeletionTime partitionDeletion = DeletionTime.LIVE;
            @Nullable
            private PreparedRow prepared = firstPrepared;
            /** The last row of the update that was read from the memtable, and whether it has a document. */
            @Nullable
            private Clustering<?> read;
            private boolean hasReadDocument;

            /**
             * A document may only take the place of another one in the index when it has done so in the memtable.
             */
            @Override
            public boolean requiresAtomicUpdates()
            {
                return true;
            }

            @Override
            public void begin()
            {
                isStarted = true;
                shard.startUpdate();
            }

            @Override
            public void insertRow(Row row)
            {
                // some memtables call it also for a row that they have, or with cells that were deleted before
                if (areMerged && (shard.needsRows() || shard.hasDocument(RowKey.of(key, row.clustering(), comparator))))
                    updateRow(null, row);
                else
                    add(row, true);
            }

            /**
             * The memtable has the update already, and no other write can change the partition. It can tell about parts of
             * a row one after the other, of which the first has the document of all.
             *
             * @return false if there is nothing left of the row
             */
            private boolean addFromMemtable(Clustering<?> clustering)
            {
                if (read != null && read.equals(clustering))
                    return hasReadDocument;
                Partition partition = memtable.getPartition(key);
                Row row = partition == null ? null : partition.getRow(clustering);
                hasReadDocument = row != null && add(row, true);
                read = clustering;
                return hasReadDocument;
            }

            /**
             * @return whether the row has a document
             */
            private boolean add(Row row, boolean isWhole)
            {
                try
                {
                    byte[] clustering = comparator.size() == 0 ? null : RowKey.bytesOf(row.clustering(), comparator);
                    // a document that isn't the newest one does no harm, because searches read the row of each hit
                    RowDocument document = isWhole ? documents.documentOf(key, row) : null;
                    if (!row.deletion().isLive() && areMerged && document != null)
                        shard.onDeletionOfPart();
                    else if (!row.deletion().isLive())
                        shard.delete(key, clustering, row.deletion().time().markedForDeleteAt(), memtable, write);
                    if (document != null)
                    {
                        if (document.isDeletion())
                            shard.delete(key, clustering, document.timestamp(), memtable, write);
                        else
                            add(clustering, row.clustering(), document);
                    }
                    needsFlush |= shard.isNearlyFull();
                    return document != null;
                }
                catch (Throwable t)
                {
                    // the table has the document, and a flush reads it there
                    shard.hasFailed = true;
                    hasFailed = true;
                    needsFlush = true;
                    throw t;
                }
            }

            private void add(@Nullable byte[] bytes, Clustering<?> clustering, RowDocument document)
            {
                PreparedRow added = prepared(clustering, document);
                shard.add(key, bytes, document.timestamp(), document.oldestTimestamp(), added, memtable, write);
                // the others are released together
                if (added != prepared)
                    added.document.release();
            }

            private PreparedRow prepared(Clustering<?> clustering, RowDocument document)
            {
                while (prepared != null && comparator.compare(prepared.clustering, clustering) < 0)
                    prepared = prepared.next;
                // the memtable can have chosen another document with the same write time
                return prepared != null && prepared.prepared.hasSameContent(document) ? prepared : prepare(clustering, document);
            }

            @Override
            public void partitionDelete(DeletionTime deletionTime)
            {
                try
                {
                    // a write can have newer parts of the row, and then a search has to find it in between
                    if (areMerged && addFromMemtable(Clustering.EMPTY))
                        shard.onDeletionOfPart();
                    else
                        shard.deletePartition(key, deletionTime.markedForDeleteAt(), memtable, write);
                    partitionDeletion = deletionTime;
                    needsFlush |= shard.isNearlyFull();
                }
                catch (Throwable t)
                {
                    shard.hasFailed = true;
                    hasFailed = true;
                    needsFlush = true;
                    throw t;
                }
            }

            /** Not every memtable takes back what it has told the index if a write fails. */
            private boolean isDeleted()
            {
                try (OpOrder.Group reading = baseCfs.readOrdering.start())
                {
                    Partition partition = memtable.getPartition(key);
                    return partition != null && partition.partitionLevelDeletion().markedForDeleteAt() >= partitionDeletion.markedForDeleteAt();
                }
            }

            @Override
            public void updateRow(Row oldRow, Row newRow)
            {
                // has the cells that differ from the old ones
                if (!areMerged || !addFromMemtable(newRow.clustering()))
                    add(newRow, !areMerged);
                else if (!newRow.deletion().isLive())
                    shard.onDeletionOfPart();
            }

            @Override
            public void removeRowData(Row row)
            {
                if (areMerged)
                    addFromMemtable(row.clustering());
            }

            @Override
            public void afterPut()
            {
                if (isStarted)
                    shard.finishUpdate();
                for (PreparedRow row = firstPrepared; row != null; row = row.next)
                    row.document.release();
                // searches leave out older rows then, so the newer ones of the update have to be there
                if (!partitionDeletion.isLive() && comparator.size() > 0 && !hasFailed && isDeleted())
                    ofMemtable.addDeletedPartition(key, partitionDeletion.markedForDeleteAt());
                if (shard.takeComparisonDue())
                    group.compareMemtables();
                // here the write has no lock of the memtable any more
                if (needsFlush)
                    ofMemtable.requestFlush(memtable);
            }
        };
    }

    @Override
    public OptionalLong countRanges(PartitionRangeReadCommand command, List<AbstractBounds<PartitionPosition>> ranges, PageLimit work)
    {
        return JsonCount.countRanges(group, command, expression(command), ranges, work);
    }

    @Override
    protected OptionalLong tryCount(PartitionRangeReadCommand command, @Nullable ReadExecutionController local,
                                    @Nullable ConsistencyLevel consistency, Dispatcher.RequestTime requestTime,
                                    ToLongFunction<PartitionRangeReadCommand> read)
    {
        return JsonCount.tryCount(group, command, expression(command), local, consistency, requestTime, read);
    }

    @Override
    public Searcher searcherFor(ReadCommand command)
    {
        return new JsonIndexSearcher(baseCfs, group, command, expression(command));
    }

    @Override
    public SortedEntries sortedEntries(JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges, @Nullable SortedPlace after, int limit, long nowInSec, SearchLimit work)
    {
        if (expression.query().sort().search() != null)
            return new JsonScoredEntries(baseCfs, group, expression, ranges, after, limit, nowInSec, new RepeatableWork(work));
        return new JsonSortedEntries(baseCfs, group, expression, ranges, after, limit, nowInSec, work);
    }

    @Override
    public UnorderedSearch unorderedSearch(PartitionRangeReadCommand query, List<AbstractBounds<PartitionPosition>> ranges, @Nullable RowKey after,
                                           ReadExecutionController controller, PageLimit work)
    {
        return new JsonMatches(group, query, expression(query), ranges, after, group.view(ranges, true, work), true, null, controller, work);
    }

    @Override
    public FilteredKeys filteredKeys(JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges, @Nullable ReplicatedRanges replicated, long nowInSec, SearchLimit work)
    {
        return new JsonFilteredKeys(baseCfs, group, expression, ranges, JsonIndexGroup.isIn(replicated), nowInSec, work, Prefetches::new);
    }

    @Override
    @Nullable
    public KeyFilter keyFilter(RowFilter.CustomExpression expression, List<AbstractBounds<PartitionPosition>> ranges, Predicate<SSTableReader> isInRanges, PrimaryKey.Factory keys, long nowInSec, QueryContext context)
    {
        JsonExpression json = (JsonExpression) expression;
        if (json.query().filter().kind() == Filter.Kind.EVERY_DOCUMENT)
            return null;
        SearchLimit work = PageLimit.ofFilter().withCheck(context::checkpoint);
        FilteredKeys filtered = new JsonFilteredKeys(baseCfs, group, json, ranges, isInRanges, nowInSec, work, () -> context.vectorPrefetches().part());
        return new JsonKeyFilter(filtered, keys, baseCfs.metadata().comparator);
    }

    @Override
    public CassandraException explainFailure(ReadFailureException failure, ReadCommand command)
    {
        return ExpensiveSearch.explain(failure, command, false, false);
    }

    @Override
    public PartitionIterator explainFailures(PartitionIterator rows, ReadCommand command)
    {
        return ExpensiveSearch.explainFailures(rows, command);
    }

    @Override
    public TextStatistics statisticsOfStart(TextQuery query, @Nullable ReplicatedRanges replicated, SearchLimit work)
    {
        TextStatistics ofBestWords = group.statisticsOfStart(query, replicated, work);
        return ofBestWords != null ? ofBestWords : group.statistics(query, replicated, false, work);
    }

    @Override
    public TextStatistics statistics(TextQuery query, @Nullable List<AbstractBounds<PartitionPosition>> partitions, @Nullable ReplicatedRanges replicated, boolean isForCount, SearchLimit work)
    {
        return partitions == null ? group.statistics(query, replicated, isForCount, work) : group.statistics(query, partitions, work);
    }

    @Override
    public ChosenWords chosenWords(RankedText ranked, @Nullable List<AbstractBounds<PartitionPosition>> partitions, @Nullable ReplicatedRanges replicated, SearchLimit work)
    {
        return group.chosenWords(ranked, partitions, replicated, work);
    }
}
