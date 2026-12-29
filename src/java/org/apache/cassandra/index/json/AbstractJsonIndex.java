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

package org.apache.cassandra.index.json;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import javax.annotation.Nullable;


import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.Ordering;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.CassandraException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.gms.DataStaxFeatureSupport;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.SingletonIndexQueryPlan;
import org.apache.cassandra.index.TargetParser;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentValidator;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.ParsedDocument;
import org.apache.cassandra.index.json.model.SpecialNames;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.search.ExpensiveSearch;
import org.apache.cassandra.index.json.search.SearchCounts;
import org.apache.cassandra.index.json.search.SortedQueryPager;
import org.apache.cassandra.index.json.text.ChosenWords;
import org.apache.cassandra.index.json.text.KeyCount;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.index.json.vector.VectorColumn;
import org.apache.cassandra.index.json.vector.VectorEntries;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.index.sai.disk.json.PreparedDocument;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.pager.QueryPager;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * What a JSON index is to its clients, however it stores its entries: the options, the documents and the queries it
 * accepts, and the test of a row. The index of a table with one row per partition, on a column of type {@code text}.
 */
public abstract class AbstractJsonIndex implements Index
{
    /** The paths whose strings are found by any three of their characters, for patterns that begin with a wildcard. */
    public static final String PATTERN_PATHS_OPTION = "pattern_paths";
    /** The paths whose texts are cut into words, with the analyzers of SAI's options {@code index_analyzer} and {@code query_analyzer}. */
    public static final String TEXT_PATHS_OPTION = "text_paths";
    /** Those of the text paths that are also searched with what somebody has typed so far. */
    public static final String TYPING_PATHS_OPTION = "typing_paths";

    private static final String DELETED_ROW_IN_UPDATE_ERROR = "A batch can't delete a range or a partition and write a row in it, unless the row has a later timestamp";

    /** Those for typing are counted as well. Each one takes room in every segment and memtable. */
    private static final int MAX_TEXT_FIELDS = 64;

    /** The column that {@code $vector} means, needed if the table has several with vectors. */
    public static final String VECTOR_COLUMN_OPTION = "vector_column";

    /** Of a search for vectors, as in SAI. */
    private static final int MAX_VECTOR_LIMIT = 1000;

    /** The bytes of a string that a sort compares. */
    public static final int SORT_KEY_BYTES = 256;

    protected static final DocumentLimits LIMITS = DocumentLimits.WRITE;

    protected final ColumnFamilyStore baseCfs;
    protected final ColumnMetadata column;
    /** In the form of {@link EscapedPaths}. */
    protected final List<String> patternPaths;
    protected final Set<String> setOfPatternPaths;
    private final TextPaths textPaths;
    /** A shorter document isn't analyzed before its write. */
    private final int minBytesToCount;
    private final IndexMetadata metadata;
    /** By the name in an ORDER BY, or an empty one for the column that {@code $vector} means. They don't change once they are there. */
    private final Map<String, VectorColumn> vectorColumns = new ConcurrentHashMap<>();
    @Nullable
    private final IdType idType;

    protected AbstractJsonIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
    {
        this.baseCfs = baseCfs;
        this.metadata = metadata;
        TableMetadata table = baseCfs.metadata();
        this.column = target(metadata.options, table);
        this.patternPaths = paths(metadata.options, PATTERN_PATHS_OPTION);
        this.setOfPatternPaths = Set.copyOf(patternPaths);
        this.textPaths = textPaths(metadata.options);
        this.minBytesToCount = KeyCount.minBytesToCount(textPaths(), !patternPaths.isEmpty());
        List<ColumnMetadata> keyColumns = table.partitionKeyColumns();
        this.idType = keyColumns.size() == 1 ? new IdType(keyColumns.get(0).type, LIMITS.maxNumberLength) : null;
    }

    /**
     * Called by the schema with the options of the statement, but for the class of the index.
     *
     * @return the options that are not known
     */
    public static Map<String, String> validateOptions(Map<String, String> options, TableMetadata table)
    {
        target(options, table);
        paths(options, PATTERN_PATHS_OPTION);
        textPaths(options).close();
        if (options.containsKey(VECTOR_COLUMN_OPTION))
            VectorColumn.column(table, options.get(VECTOR_COLUMN_OPTION));
        Map<String, String> unknown = new HashMap<>(options);
        unknown.remove(IndexTarget.TARGET_OPTION_NAME);
        unknown.remove(PATTERN_PATHS_OPTION);
        unknown.remove(TEXT_PATHS_OPTION);
        unknown.remove(TYPING_PATHS_OPTION);
        unknown.remove(VECTOR_COLUMN_OPTION);
        unknown.remove(LuceneAnalyzer.INDEX_ANALYZER);
        unknown.remove(LuceneAnalyzer.QUERY_ANALYZER);
        return unknown;
    }

    /**
     * The schema of a JSON index reaches every node of the cluster, and one of an older release doesn't have its class.
     *
     * In a storage_compatibility_mode for going back to such a release its nodes wouldn't start any more. An index that is there already isn't refused.
     *
     * @throws InvalidRequestException if a node, also one that is down, isn't known to have JSON indexes, or the nodes can still go back
     */
    public static void validateSupportedByAllNodes(TableMetadata table)
    {
        StorageCompatibilityMode mode = StorageCompatibilityMode.onDisk();
        if (mode != StorageCompatibilityMode.UPGRADING && mode != StorageCompatibilityMode.NONE)
            throw new InvalidRequestException("Cannot create a JSON index while storage_compatibility_mode is " + mode + "; set storage_compatibility_mode to UPGRADING or NONE");

        if (DatabaseDescriptor.getNewFeaturePeerVersionCheck() == Config.NewFeaturePeerVersionCheck.none)
            return;
        Set<InetAddressAndPort> unsupported = DataStaxFeatureSupport.nodesNotSupporting(DataStaxFeatureSupport.nodesOfSchemaChange(table.keyspace), MessagingService::supportsJsonIndex);
        if (!unsupported.isEmpty())
            throw new InvalidRequestException("Cannot create a JSON index while there are nodes on a messaging version without them: nodes " + unsupported +
                                              " don't support it. Upgrade all nodes first");
    }

    /** Called only for CREATE INDEX. An index already in the schema must open on every node. */
    public static Runnable prepareIndexCreation(TableMetadata table)
    {
        if (!table.clusteringColumns().isEmpty() && !CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS.getBoolean())
            throw new InvalidRequestException("A JSON index needs a table without clustering columns");
        return () -> validateSupportedByAllNodes(table);
    }

    private static ColumnMetadata target(Map<String, String> options, TableMetadata table)
    {
        if (!table.staticColumns().isEmpty())
            throw new InvalidRequestException("A JSON index needs a table without static columns");

        Pair<ColumnMetadata, IndexTarget.Type> target = TargetParser.parse(table, options.get(IndexTarget.TARGET_OPTION_NAME));
        if (target == null)
            throw new InvalidRequestException("Failed to retrieve target column for: " + options.get(IndexTarget.TARGET_OPTION_NAME));
        if (!target.left.isRegular() || !(target.left.type instanceof UTF8Type))
            throw new InvalidRequestException("A JSON index needs a regular column of type text, unlike " + target.left.name);
        return target.left;
    }

    private static List<String> paths(Map<String, String> options, String name)
    {
        String option = options.get(name);
        if (option == null)
            return Collections.emptyList();

        List<String> paths = new ArrayList<>();
        for (String entry : option.split(",", -1))
        {
            try
            {
                List<String> segments = EscapedPaths.split(entry.trim());
                String path = EscapedPaths.join(segments);
                if (path.isEmpty() || paths.contains(path))
                    throw new InvalidRequestException("Empty or repeated path in " + name + ": " + option);
                for (String segment : segments)
                {
                    if (segment.equals("*"))
                        throw new InvalidRequestException("A path in " + name + " can't have a wildcard: " + EscapedPaths.quote(path));
                    if (EscapedPaths.isAllDigits(segment) || segment.startsWith("$") || segments.get(0).equals(SpecialNames.ID))
                        throw new InvalidRequestException("A path in " + name + " can't have the segment " + EscapedPaths.quote(segment));
                }
                paths.add(path);
            }
            catch (IllegalArgumentException e)
            {
                throw new InvalidRequestException("Invalid path in " + name + ": " + e.getMessage());
            }
        }
        return Collections.unmodifiableList(paths);
    }

    private static TextPaths textPaths(Map<String, String> options)
    {
        List<String> paths = paths(options, TEXT_PATHS_OPTION);
        String indexAnalyzer = options.get(LuceneAnalyzer.INDEX_ANALYZER);
        String queryAnalyzer = options.get(LuceneAnalyzer.QUERY_ANALYZER);
        if (indexAnalyzer != null && paths.isEmpty())
            throw new InvalidRequestException(LuceneAnalyzer.INDEX_ANALYZER + " needs " + TEXT_PATHS_OPTION);
        if (queryAnalyzer != null && indexAnalyzer == null)
            throw new InvalidRequestException("Cannot specify " + LuceneAnalyzer.QUERY_ANALYZER + " without " + LuceneAnalyzer.INDEX_ANALYZER);

        List<String> typingPaths = paths(options, TYPING_PATHS_OPTION);
        if (!paths.containsAll(typingPaths))
            throw new InvalidRequestException("The paths in " + TYPING_PATHS_OPTION + " must be in " + TEXT_PATHS_OPTION + ": " + options.get(TYPING_PATHS_OPTION));

        List<TextPaths.Definition> definitions = new ArrayList<>(paths.size());
        for (String path : paths)
            definitions.add(new TextPaths.Definition(path, indexAnalyzer, queryAnalyzer, typingPaths.contains(path)));
        TextPaths textPaths = new TextPaths(definitions);
        if (textPaths.size() > MAX_TEXT_FIELDS)
        {
            textPaths.close();
            throw new InvalidRequestException("An index can have at most " + MAX_TEXT_FIELDS + " text fields, one for each path in " + TEXT_PATHS_OPTION +
                                              " and another one for each in " + TYPING_PATHS_OPTION);
        }
        return textPaths;
    }

    /**
     * @param ranges sorted and without overlaps
     * @param after the place of the last row of the page before, {@code null} for the first page
     * @param limit the rows that are wanted. The entries go on after so many, as some of them are rejected
     * @param work of the page on this node, to be checked while entries are looked for
     * @return the entries of this replica, for a query that {@link #validate} has accepted
     */
    public abstract SortedEntries sortedEntries(JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges, @Nullable SortedPlace after,
                                                int limit, SearchLimit work);

    /**
     * The filter can be one that no document matches, as when a query names nothing but keys. Then there are none here, and an index that has no condition for
     * it must not take it for every document.
     *
     * @param expression whose filter some documents don't match, unless the query names its partitions
     * @param ranges sorted and without overlaps
     * @param work of the page on this node
     */
    public abstract FilteredKeys filteredKeys(JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges, SearchLimit work);

    /**
     * @param command sorted by the similarity to a vector, which {@link #validate} has accepted
     * @param ranges sorted and without overlaps
     * @param after the place after which the entries go on, {@code null} for the first ones
     * @param work of the page on this node
     * @return the entries of this replica
     */
    public final SortedEntries vectorEntries(PartitionRangeReadCommand command, List<AbstractBounds<PartitionPosition>> ranges, @Nullable SortedPlace after,
                                             SearchLimit work)
    {
        return vectorEntries(command, ranges, after, 1, work);
    }

    /**
     * @param searches of the query on this node, which share the candidates that it sets
     */
    public final SortedEntries vectorEntries(PartitionRangeReadCommand command, List<AbstractBounds<PartitionPosition>> ranges, @Nullable SortedPlace after,
                                             int searches, SearchLimit work)
    {
        VectorColumn vectors = expression(command).vectors();
        vectors.checkQueryable(baseCfs.indexManager);
        return new VectorEntries(baseCfs, this, expression(command), vectors, command.columnFilter(), ranges, after, searches, command.limits().count(), command.nowInSec(), work);
    }

    /**
     * @param name in the ORDER BY of the statement, {@code null} for the column that {@code $vector} means
     * @throws IndexNotAvailableException if the column has no index
     */
    private VectorColumn vectorColumn(@Nullable String name)
    {
        String key = name == null ? "" : name;
        VectorColumn current = vectorColumns.get(key);
        if (current != null && !current.isDropped())
            return current;
        current = VectorColumn.of(baseCfs.metadata(), name == null ? metadata.options.get(VECTOR_COLUMN_OPTION) : name, baseCfs.indexManager);
        if (current == null)
            throw new IndexNotAvailableException(baseCfs.metadata());
        vectorColumns.put(key, current);
        return current;
    }

    /**
     * @param ranked from a paging state, with the hashes of the words that were chosen for a pattern
     * @param partitions as for {@link #statistics}
     * @return the words of this replica that have them, whatever its token ranges are
     */
    public abstract ChosenWords chosenWords(RankedText ranked, @Nullable List<AbstractBounds<PartitionPosition>> partitions, SearchLimit work);

    /**
     * @param partitions that the query names, sorted and without overlaps, whose rows count alone. Words that only others have aren't in the answer, and don't
     * cut the walk through those of a pattern short. {@code null} for all rows
     * @return what this replica has for the weights of the words, whatever its token ranges are
     */
    public abstract TextStatistics statistics(TextQuery query, @Nullable List<AbstractBounds<PartitionPosition>> partitions, SearchLimit work);

    /**
     * The same for all rows and a query that {@link TextQuery#hasStoredCounts}, with only the most frequent words.
     */
    public TextStatistics statisticsOfStart(TextQuery query, SearchLimit work)
    {
        return statistics(query, null, work);
    }

    /**
     * @param path in the form of {@link EscapedPaths}
     */
    public boolean hasPatternPath(String path)
    {
        return patternPaths.contains(path);
    }

    /**
     * @return {@code null} when the index has none
     */
    @Nullable
    public TextPaths textPaths()
    {
        return textPaths.size() == 0 ? null : textPaths;
    }

    /**
     * @return the expression of a command on a JSON index
     */
    public static JsonExpression expression(ReadCommand command)
    {
        RowFilter.CustomExpression expression = command.rowFilter().customExpression;
        if (expression instanceof JsonExpression)
            return (JsonExpression) expression;
        throw new IllegalArgumentException("Not a query on a JSON index");
    }

    @Override
    public JsonExpression customExpressionFor(TableMetadata table, ByteBuffer value)
    {
        return new JsonExpression(table, metadata, value, column, idType, textPaths, this::vectorColumn);
    }

    @Override
    public boolean supportsOrderingInExpression(Ordering.Expression ordering)
    {
        if (!(ordering instanceof Ordering.Ann))
            throw new InvalidRequestException("A query on a JSON index can only have ORDER BY with ANN OF a vector. For another order use \"sort\" in the expression");
        VectorColumn.column(baseCfs.metadata(), ordering.getColumn().name.toString());
        return !CassandraRelevantProperties.JSON_INDEX_VECTORS_BY_SAI.getBoolean();
    }

    @Override
    public boolean isFilterOfOrdering(Ordering.Expression ordering)
    {
        return ordering instanceof Ordering.Ann && CassandraRelevantProperties.JSON_INDEX_VECTORS_BY_SAI.getBoolean();
    }

    /**
     * All candidates are compared with their full vectors, so there is no search without that.
     */
    @Override
    public JsonExpression customExpressionFor(TableMetadata table, ByteBuffer value, ColumnMetadata vectors, ByteBuffer vector, ANNOptions annOptions)
    {
        if (annOptions.usePruning != null)
            throw new InvalidRequestException("A query on a JSON index doesn't support the ANN option " + ANNOptions.USE_PRUNING_OPTION_NAME);
        int candidates = annOptions.rerankK == null ? 0 : annOptions.rerankK;
        if (annOptions.rerankK != null && (candidates < 1 || candidates > SortOrder.MAX_CANDIDATES))
            throw new InvalidRequestException("The ANN option " + ANNOptions.RERANK_K_OPTION_NAME + " of a query on a JSON index must be from 1 to " + SortOrder.MAX_CANDIDATES + ", not " + candidates);
        return customExpressionFor(table, OrderedValue.serialize(value, vectors, vector, candidates));
    }

    @Override
    public void validate(ReadCommand command)
    {
        JsonExpression expression = expression(command);
        SortOrder sort = expression.query().sort();
        // a sort by $vector is in the filter as well, as the order of the vector index
        if (sort != null && annExpressions(command.rowFilter()) > (sort.vector() == null ? 0 : 1))
            throw new InvalidRequestException(JsonExpression.TWO_ORDERS);
        validateRestrictions(command);
        if (sort != null && sort.vector() != null)
            validateVector(expression, sort, command.limits());
    }

    private static int annExpressions(RowFilter filter)
    {
        int count = 0;
        for (RowFilter.Expression expression : filter.root().expressions())
        {
            if (expression.operator() == Operator.ANN)
                count++;
        }
        return count;
    }

    static String needsVectorIndex(String order, ColumnMetadata vectors)
    {
        return order + " needs a StorageAttachedIndex on the column " + vectors.name;
    }

    private void validateVector(JsonExpression expression, SortOrder sort, DataLimits limits)
    {
        String order = expression.isOrderedByStatement() ? "An ORDER BY with ANN OF" : "A sort by $vector";
        VectorColumn target = VectorColumn.of(baseCfs.metadata(), expression.orderColumn().name.toString(), baseCfs.indexManager);
        if (target == null)
            throw new InvalidRequestException(needsVectorIndex(order, expression.orderColumn()));
        target.validate(sort.vector());
        if (limits.count() > MAX_VECTOR_LIMIT)
            throw new InvalidRequestException(order + " needs a LIMIT of at most " + MAX_VECTOR_LIMIT);
        if (sort.candidates() > 0 && sort.candidates() < limits.count())
            throw new InvalidRequestException("The query has a LIMIT of " + limits.count() + " and needs at least as many candidates, not " + sort.candidates());
    }

    /**
     * The partitions of a table with clustering columns are searched as a whole, and each of its rows is one of the answer.
     */
    private static void validateClauses(ReadCommand command)
    {
        DataLimits limits = command.limits();
        String clause = null;
        if (limits.isDistinct())
            clause = "DISTINCT";
        else if (limits.isGroupByLimit())
            clause = "GROUP BY";
        else if (limits.perPartitionCount() != DataLimits.NO_LIMIT)
            clause = "PER PARTITION LIMIT";
        else if (!command.clusteringIndexFilter(((SinglePartitionReadCommand) command).partitionKey()).selectsAllPartition())
            clause = "a restriction of the clustering columns";
        if (clause != null)
            throw new InvalidRequestException("A query on the JSON index of a table with clustering columns can't have " + clause);
        if (expression(command).query().usesId())
            throw new InvalidRequestException("The path " + SpecialNames.ID + " can't be used on a table with clustering columns. Name the partitions with = or IN instead");
    }

    private static void validateRestrictions(ReadCommand command)
    {
        boolean allowsPartitions = CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS.getBoolean();
        boolean hasClusterings = command.metadata().comparator.size() > 0;
        if (hasClusterings && !allowsPartitions)
            throw new InvalidRequestException("A query on the JSON index of a table with clustering columns needs " + CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS.getKey() + " on this node");
        if (hasClusterings && !(command instanceof SinglePartitionReadCommand))
        {
            boolean isWholeRing = command.dataRange().keyRange().left.isMinimum() && command.dataRange().keyRange().right.isMinimum();
            throw new InvalidRequestException((isWholeRing ? "" : "The token function can't be used here. ") +
                                              "A query on the JSON index of a table with clustering columns has to name its partitions, with = or IN for each column of the partition key");
        }
        boolean namesPartition = command instanceof SinglePartitionReadCommand && allowsPartitions;
        boolean isOfRange = command instanceof PartitionRangeReadCommand && !command.isSinglePartition();
        // rows are found by their documents alone: another replica could have the other column that makes a row match
        if (command.rowFilter().root.size() > (command.rowFilter().hasANN() ? 2 : 1) || !(namesPartition || isOfRange))
            throw new InvalidRequestException("A query on a JSON index can't have another restriction beside the expression");
        if (hasClusterings)
            validateClauses(command);
    }

    @Override
    public void validate(PartitionUpdate update, ClientState state)
    {
        StorageAttachedIndex.validateClusterings(update, metadata.name);
        // without clusterings a row and the deletion of its partition are merged, as a row and its own deletion are
        if (update.hasDroppedLiveData() && update.metadata().comparator.size() > 0)
            throw new InvalidRequestException(DELETED_ROW_IN_UPDATE_ERROR);
        for (Row row : update.rows())
        {
            if (isDeletedInUpdate(row, update))
                throw new InvalidRequestException(DELETED_ROW_IN_UPDATE_ERROR);
            Cell<?> document = row.getCell(column);
            if (document == null || document.isTombstone())
                continue;
            ByteBuffer json = document.buffer();
            ParsedDocument parsed;
            try
            {
                parsed = DocumentValidator.validate(json, LIMITS);
            }
            catch (InvalidJsonException e)
            {
                throw new InvalidRequestException("Invalid document in column " + column.name + ": " + e.getMessage());
            }
            if (json.remaining() >= minBytesToCount)
                new PreparedDocument(json, setOfPatternPaths, textPaths(), parsed, new KeyCount(column.name.toString())).release();
        }
    }

    /**
     * The deletion would win without an error if both have the same time, as in a batch that replaces the rows of a partition.
     */
    private static boolean isDeletedInUpdate(Row row, PartitionUpdate update)
    {
        if (update.metadata().comparator.size() == 0 || update.deletionInfo().isLive())
            return false;
        RangeTombstone range = update.deletionInfo().rangeCovering(row.clustering());
        long deletedAt = update.partitionLevelDeletion().markedForDeleteAt();
        if (range != null)
            deletedAt = Math.max(deletedAt, range.deletionTime().markedForDeleteAt());
        if (!row.primaryKeyLivenessInfo().isEmpty() && row.primaryKeyLivenessInfo().timestamp() <= deletedAt)
            return true;
        for (Cell<?> cell : row.cells())
        {
            if (!cell.isTombstone() && cell.timestamp() <= deletedAt)
                return true;
        }
        return false;
    }

    @Override
    public boolean isQueryable(Status status)
    {
        return status == Status.BUILD_SUCCEEDED || status == Status.UNKNOWN;
    }

    @Override
    public IndexMetadata getIndexMetadata()
    {
        return metadata;
    }

    @Override
    public Callable<?> getMetadataReloadTask(IndexMetadata indexMetadata)
    {
        return null;
    }

    @Override
    public boolean dependsOn(ColumnMetadata column)
    {
        return this.column.name.equals(column.name);
    }

    @Override
    public boolean supportsExpression(RowFilter.Expression expression)
    {
        return expression instanceof JsonExpression && ((JsonExpression) expression).getTargetIndex().name.equals(metadata.name);
    }

    @Override
    public boolean supportsExpression(ColumnMetadata column, Operator operator)
    {
        return false;
    }

    @Nullable
    public QueryPlan queryPlanFor(RowFilter filter)
    {
        return supportsExpression(filter.customExpression) ? new JsonQueryPlan(filter) : null;
    }

    private final class JsonQueryPlan extends SingletonIndexQueryPlan
    {
        private JsonQueryPlan(RowFilter filter)
        {
            super(AbstractJsonIndex.this, filter);
        }

        /**
         * No estimate tells how many rows match, so all ranges are asked at once, as for SAI.
         */
        @Override
        public boolean shouldEstimateInitialConcurrency()
        {
            return false;
        }

        /**
         * Queries are checked by {@link AbstractJsonIndex#validateRestrictions}.
         */
        @Override
        public boolean supportsPartitionKeyIN()
        {
            return true;
        }

        /**
         * A search with an order has a pager of its own.
         */
        @Override
        public boolean supportsMultiRangeReadCommand()
        {
            return ((JsonExpression) postIndexQueryFilter().customExpression).query().sort() == null;
        }

        @Override
        public QueryPager pagerFor(PartitionRangeReadCommand command, @Nullable PagingState state)
        {
            return expression(command).query().sort() == null ? null : new SortedQueryPager(withVectors(command), state);
        }

        /**
         * @return a command that also reads the vectors if the query sorts by them, which the coordinator needs for the order of the rows
         */
        private PartitionRangeReadCommand withVectors(PartitionRangeReadCommand command)
        {
            if (expression(command).query().sort().vector() == null)
                return command;
            ColumnFilter columns = command.columnFilter();
            ColumnMetadata vectors = expression(command).vectorColumn();
            if (columns.fetches(vectors) && columns.fetchedColumnIsQueried(vectors))
                return command;
            columns = ColumnFilter.selection(command.metadata(), columns.queriedColumns().mergeTo(RegularAndStaticColumns.of(vectors)), false);
            return PartitionRangeReadCommand.create(command.metadata(), command.nowInSec(), columns, command.rowFilter(), command.limits(), command.dataRange(),
                                                    command.indexQueryPlan(), command.isTrackingWarnings());
        }

        @Override
        public QueryPager pagerFor(SinglePartitionReadCommand.Group group, @Nullable PagingState state)
        {
            return expression(group.queries.get(0)).query().sort() == null ? null : new SortedQueryPager(group, this::withVectors, state);
        }

        @Override
        public CassandraException explainFailure(ReadFailureException failure, ReadCommand command)
        {
            return ExpensiveSearch.explain(failure, command, false, false);
        }

        @Override
        public Function<PartitionIterator, PartitionIterator> postProcessor(ReadCommand command)
        {
            return rows -> ExpensiveSearch.explainFailures(rows, command);
        }
    }

    /**
     * Called at the end of each search on this node, also of one that fails.
     */
    public void onSearchEnd(SearchCounts search)
    {
    }

    @Override
    public AbstractType<?> customExpressionValueType()
    {
        return UTF8Type.instance;
    }

    /**
     * The index gives candidates, so the expression stays.
     */
    @Override
    public RowFilter getPostIndexQueryFilter(RowFilter filter)
    {
        return filter;
    }
}
