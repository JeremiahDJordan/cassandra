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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.function.Function;
import java.util.function.ToLongFunction;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterables;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.Ordering;
import org.apache.cassandra.cql3.restrictions.DocumentSearch;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.CassandraException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.gms.DataStaxFeatureSupport;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.SingletonIndexQueryPlan;
import org.apache.cassandra.index.TargetParser;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.SpecialNames;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.search.ExpensiveSearch;
import org.apache.cassandra.index.json.search.JsonOrder;
import org.apache.cassandra.index.json.search.JsonSortedPager;
import org.apache.cassandra.index.json.search.JsonSortedSearcher;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.json.search.SearchCounts;
import org.apache.cassandra.index.json.text.ChosenWords;
import org.apache.cassandra.index.json.text.KeyCount;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.index.json.vector.VectorColumn;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.pager.QueryPager;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedOrder;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * What a JSON index is to its clients, however it stores its entries: the options, the documents and the queries it
 * accepts, and the test of a row. The index is on a column of type {@code text}, or on none for the rows of the table.
 */
public abstract class AbstractJsonIndex implements Index
{
    @VisibleForTesting
    public static final String EMPTY_FIELD_IN_BOUND_ERROR =
    "Cannot delete a range with an empty value, such as blobAsInt(0x), in a tuple or UDT field of its bounds that the type orders like a null value, from a table with the " +
    "JSON index %s: use a bound with a value in this field";

    /** The paths whose strings are found by any three of their characters, for patterns that begin with a wildcard. */
    public static final String PATTERN_PATHS_OPTION = "pattern_paths";
    /**
     * The paths whose texts are cut into words, with the analyzers of SAI's options {@code index_analyzer} and {@code query_analyzer}, or with those of the same options
     * followed by a dot and the path.
     */
    public static final String TEXT_PATHS_OPTION = "text_paths";
    /** Followed by a dot and one of the text paths, the paths whose values it collects. */
    public static final String SOURCES_OPTION = "sources";
    /** Those of the text paths that are also searched with what somebody has typed so far. */
    public static final String TYPING_PATHS_OPTION = "typing_paths";
    /**
     * Those of the text paths whose words are kept with their positions, so that a search for a phrase reads no documents. All that have the text at their own place if the
     * option isn't there, and none if it is empty.
     */
    public static final String PHRASE_PATHS_OPTION = "phrase_paths";

    /** Those for typing are counted as well. Each one takes room in every segment and memtable. */
    private static final int MAX_TEXT_FIELDS = 64;

    /** The column that {@code $vector} means, needed if the table has several with vectors. */
    public static final String VECTOR_COLUMN_OPTION = "vector_column";

    /** {@link DocumentLimits} of this index for writes. */
    public static final String MAX_MEMBERS_OPTION = "max_members";
    public static final String MAX_ARRAY_ELEMENTS_OPTION = "max_array_elements";
    public static final String MAX_VALUES_OPTION = "max_values";
    public static final Set<String> LIMIT_OPTIONS = Set.of(MAX_MEMBERS_OPTION, MAX_ARRAY_ELEMENTS_OPTION, MAX_VALUES_OPTION);

    /** Of a search for vectors, as in SAI. */
    private static final int MAX_VECTOR_LIMIT = 1000;

    /** The bytes of a string that a sort compares. */
    public static final int SORT_KEY_BYTES = 256;

    protected static final DocumentLimits LIMITS = DocumentLimits.write();

    @VisibleForTesting
    public static volatile JsonIndexSettings settings = JsonIndexSettings.fromProperty();

    protected final ColumnFamilyStore baseCfs;
    /** {@code null} if the documents are the rows of the table. */
    @Nullable
    protected final ColumnMetadata column;
    protected final DocumentSource documents;
    /** In the form of {@link EscapedPaths}. */
    protected final List<String> patternPaths;
    protected final Set<String> setOfPatternPaths;
    private final TextPaths textPaths;
    /** A shorter document isn't analyzed before its write. */
    private final int minBytesToCount;
    private final IndexMetadata metadata;
    @Nullable
    private final Integer maxMembers;
    @Nullable
    private final Integer maxArrayElements;
    @Nullable
    private final Integer maxValues;
    @Nullable
    private final IdType idType;

    protected AbstractJsonIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
    {
        this.baseCfs = baseCfs;
        this.metadata = metadata;
        TableMetadata table = baseCfs.metadata();
        this.column = target(metadata.options, table);
        this.documents = column == null ? new RowDocuments(baseCfs::metadata) : new ColumnDocuments(column);
        this.patternPaths = paths(metadata.options, PATTERN_PATHS_OPTION);
        this.setOfPatternPaths = Set.copyOf(patternPaths);
        this.textPaths = textPaths(metadata.options);
        this.maxMembers = limit(metadata.options, MAX_MEMBERS_OPTION);
        this.maxArrayElements = limit(metadata.options, MAX_ARRAY_ELEMENTS_OPTION);
        this.maxValues = limit(metadata.options, MAX_VALUES_OPTION);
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
        for (String option : LIMIT_OPTIONS)
        {
            if (limit(options, option) != null && options.get(IndexTarget.TARGET_OPTION_NAME).isEmpty())
                throw new InvalidRequestException("The option " + option + " is for an index on a column with documents, not for one of whole rows");
        }
        Map<String, String> unknown = new HashMap<>(options);
        unknown.remove(IndexTarget.TARGET_OPTION_NAME);
        unknown.remove(PATTERN_PATHS_OPTION);
        unknown.remove(TEXT_PATHS_OPTION);
        unknown.remove(TYPING_PATHS_OPTION);
        unknown.remove(PHRASE_PATHS_OPTION);
        unknown.remove(VECTOR_COLUMN_OPTION);
        unknown.keySet().removeAll(LIMIT_OPTIONS);
        unknown.remove(LuceneAnalyzer.INDEX_ANALYZER);
        unknown.remove(LuceneAnalyzer.QUERY_ANALYZER);
        unknown.keySet().removeIf(AbstractJsonIndex::isOptionOfPath);
        return unknown;
    }

    /**
     * @return {@code null} if the index doesn't have the option
     */
    @Nullable
    private static Integer limit(Map<String, String> options, String name)
    {
        String option = options.get(name);
        if (option == null)
            return null;
        try
        {
            int limit = Integer.parseInt(option.trim());
            if (DocumentLimits.isValid(limit))
                return limit;
        }
        catch (NumberFormatException e)
        {
            // as a number out of range
        }
        throw new InvalidRequestException("The option " + name + " must be a whole number between 1 and " + DocumentLimits.MOST_VALUES + ": " + option);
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

        Set<InetAddressAndPort> unsupported = DataStaxFeatureSupport.nodesNotSupporting(DataStaxFeatureSupport.nodesOfSchemaChange(table.keyspace), MessagingService::supportsDataStax23Features);
        if (!unsupported.isEmpty())
            throw new InvalidRequestException("Cannot create a JSON index while there are nodes on a messaging version without them: nodes " + unsupported +
                                              " don't support it. Upgrade all nodes first");
    }

    /** Called only for CREATE INDEX. An index already in the schema must open on every node. */
    public static Runnable prepareIndexCreation(TableMetadata table)
    {
        return () -> validateSupportedByAllNodes(table);
    }

    /**
     * To be called for a column that is added to a table with an index of whole rows.
     *
     * @throws InvalidRequestException if the index can't have it
     */
    public static void validateAddedColumn(ColumnIdentifier name)
    {
        RowDocuments.validateName(name);
    }

    /**
     * @return {@code null} for an index of whole rows, which has no target
     */
    @Nullable
    private static ColumnMetadata target(Map<String, String> options, TableMetadata table)
    {
        if (options.get(IndexTarget.TARGET_OPTION_NAME).isEmpty())
        {
            if (table.hasStaticColumns())
                throw new InvalidRequestException("A JSON index of whole rows needs a table without static columns");
            if (!CassandraRelevantProperties.JSON_INDEX_ROWS.getBoolean())
                throw new InvalidRequestException("A JSON index needs a column");
            if (!table.clusteringColumns().isEmpty())
                throw new InvalidRequestException("A JSON index of whole rows needs a table without clustering columns");
            for (String option : options.keySet())
            {
                if (option.startsWith(SOURCES_OPTION + '.'))
                    throw new InvalidRequestException("A JSON index of whole rows can't have the option " + option);
            }
            RowDocuments.validate(table);
            RowDocuments.validateTexts(table, TEXT_PATHS_OPTION, paths(options, TEXT_PATHS_OPTION));
            RowDocuments.validateTexts(table, PATTERN_PATHS_OPTION, paths(options, PATTERN_PATHS_OPTION));
            return null;
        }

        Pair<ColumnMetadata, IndexTarget.Type> target = TargetParser.parse(table, options.get(IndexTarget.TARGET_OPTION_NAME));
        if (target == null)
            throw new InvalidRequestException("Failed to retrieve target column for: " + options.get(IndexTarget.TARGET_OPTION_NAME));
        if (target.left.isStatic())
            throw new InvalidRequestException("A JSON index can't index the static column " + target.left.name);
        if (!target.left.isRegular() || !(target.left.type instanceof UTF8Type))
            throw new InvalidRequestException("A JSON index needs a regular column of type text, unlike " + target.left.name);
        return target.left;
    }

    private static List<String> paths(Map<String, String> options, String name)
    {
        return paths(options, name, name);
    }

    /**
     * @param name of the option, for the messages
     */
    private static List<String> paths(Map<String, String> options, String key, String name)
    {
        String option = options.get(key);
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
                boolean isOfMembers = !name.equals(PATTERN_PATHS_OPTION) && TextPaths.isOfMembers(segments);
                for (String segment : isOfMembers ? segments.subList(0, segments.size() - 1) : segments)
                {
                    if (segment.equals("*"))
                        throw new InvalidRequestException("A path in " + name + " can't have a wildcard" + (name.equals(PATTERN_PATHS_OPTION) ? "" : " other than after a dot at its end") +
                                                          ": " + EscapedPaths.quote(path));
                    String member = EscapedPaths.memberName(segment);
                    if (member == null || EscapedPaths.isAllDigits(member) || segment.startsWith("$") || segments.get(0).equals(SpecialNames.ID))
                        throw new InvalidRequestException("A path in " + name + " can't have the segment " + EscapedPaths.quote(EscapedPaths.escape(segment)));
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

    private static boolean isOptionOfPath(String option)
    {
        return option.startsWith(LuceneAnalyzer.INDEX_ANALYZER + '.') || option.startsWith(LuceneAnalyzer.QUERY_ANALYZER + '.') || option.startsWith(SOURCES_OPTION + '.');
    }

    /**
     * @param name of the option before the paths
     * @return the values of the options of single paths
     */
    private static Map<String, String> optionsOfPaths(Map<String, String> options, String name, List<String> textPaths)
    {
        Map<String, String> ofPaths = new HashMap<>();
        for (Map.Entry<String, String> option : options.entrySet())
        {
            if (!option.getKey().startsWith(name + '.'))
                continue;
            List<String> path = paths(Map.of(option.getKey(), option.getKey().substring(name.length() + 1)), option.getKey());
            if (path.size() > 1 || !textPaths.containsAll(path))
                throw new InvalidRequestException("The path of " + option.getKey() + " must be in " + TEXT_PATHS_OPTION);
            if (ofPaths.put(path.get(0), option.getValue()) != null)
                throw new InvalidRequestException("Repeated path in the options " + name + ": " + EscapedPaths.quote(path.get(0)));
        }
        return ofPaths;
    }

    /**
     * @param all by path, as they are in the options
     */
    private static List<String> sources(String path, Map<String, String> all, List<String> typingPaths)
    {
        if (!all.containsKey(path))
            return Collections.emptyList();
        String option = SOURCES_OPTION + '.' + path;
        if (TextPaths.isOfMembers(EscapedPaths.split(path)))
            throw new InvalidRequestException("A path that ends in a wildcard can't have " + SOURCES_OPTION + ": " + option);
        if (typingPaths.contains(path))
            throw new InvalidRequestException("A path with " + SOURCES_OPTION + " can't be in " + TYPING_PATHS_OPTION + ": " + EscapedPaths.quote(path));
        List<String> sources = paths(all, path, option);
        for (String source : sources)
        {
            if (all.containsKey(source))
                throw new InvalidRequestException("A path in " + option + " has " + SOURCES_OPTION + " itself: " + EscapedPaths.quote(source));
            List<String> segments = EscapedPaths.split(source);
            if (!TextPaths.isOfMembers(segments))
                continue;
            for (String other : Iterables.concat(sources, all.keySet()))
            {
                List<String> member = EscapedPaths.split(other);
                if (!other.equals(source) && member.size() == segments.size() && member.subList(0, member.size() - 1).equals(segments.subList(0, segments.size() - 1)))
                    throw new InvalidRequestException("The wildcard " + EscapedPaths.quote(source) + " in " + option + " can't stand for " + EscapedPaths.quote(other) +
                                                      ", which " + (all.containsKey(other) ? "has " + SOURCES_OPTION : "is there by itself"));
            }
        }
        return sources;
    }

    /**
     * @param collecting the paths that have the texts of others, which would be kept with their positions twice
     */
    private static List<String> phrasePaths(Map<String, String> options, List<String> textPaths, Set<String> collecting)
    {
        String option = options.get(PHRASE_PATHS_OPTION);
        if (option == null)
        {
            List<String> all = new ArrayList<>(textPaths);
            all.removeAll(collecting);
            return all;
        }
        List<String> paths = option.trim().isEmpty() ? Collections.emptyList() : paths(options, PHRASE_PATHS_OPTION);
        if (!textPaths.containsAll(paths))
            throw new InvalidRequestException("The paths in " + PHRASE_PATHS_OPTION + " must be in " + TEXT_PATHS_OPTION + ": " + option);
        return paths;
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

        Map<String, String> indexAnalyzers = optionsOfPaths(options, LuceneAnalyzer.INDEX_ANALYZER, paths);
        Map<String, String> queryAnalyzers = optionsOfPaths(options, LuceneAnalyzer.QUERY_ANALYZER, paths);

        for (String path : queryAnalyzers.keySet())
        {
            if (indexAnalyzer == null && !indexAnalyzers.containsKey(path))
                throw new InvalidRequestException("Cannot specify " + LuceneAnalyzer.QUERY_ANALYZER + '.' + path + " without " + LuceneAnalyzer.INDEX_ANALYZER +
                                                  " or " + LuceneAnalyzer.INDEX_ANALYZER + '.' + path);
        }

        List<String> typingPaths = paths(options, TYPING_PATHS_OPTION);
        if (!paths.containsAll(typingPaths))
            throw new InvalidRequestException("The paths in " + TYPING_PATHS_OPTION + " must be in " + TEXT_PATHS_OPTION + ": " + options.get(TYPING_PATHS_OPTION));

        Map<String, String> sources = optionsOfPaths(options, SOURCES_OPTION, paths);
        List<String> phrasePaths = phrasePaths(options, paths, sources.keySet());
        List<TextPaths.Definition> definitions = new ArrayList<>(paths.size());
        for (String path : paths)
        {
            // the default for queries goes with the default for documents
            String ofQueries = queryAnalyzers.getOrDefault(path, indexAnalyzers.containsKey(path) ? null : queryAnalyzer);
            TextPaths.Definition definition = new TextPaths.Definition(path, indexAnalyzers.getOrDefault(path, indexAnalyzer), ofQueries, typingPaths.contains(path), sources(path, sources, typingPaths));
            definitions.add(phrasePaths.contains(path) ? definition.withPositions() : definition);
        }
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
     * @param nowInSec the time of the query, at which values can have expired
     * @param work of the page on this node, to be checked while entries are looked for
     * @return the entries of this replica, for a query that {@link #validate} has accepted
     */
    public abstract SortedEntries sortedEntries(JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges, @Nullable SortedPlace after,
                                                int limit, long nowInSec, SearchLimit work);

    /**
     * @param query without an order, over all tokens
     * @param ranges of the search, sorted and without overlaps
     * @param after the key that the rows come after, {@code null} for all in the ranges
     * @param work of the rows that are read
     */
    public abstract UnorderedSearch unorderedSearch(PartitionRangeReadCommand query, List<AbstractBounds<PartitionPosition>> ranges, @Nullable RowKey after,
                                                    ReadExecutionController controller, PageLimit work);

    /**
     * The filter can be one that no document matches, as when a query names nothing but keys. Then there are none here, and an index that has no condition for
     * it must not take it for every document.
     *
     * @param expression whose filter some documents don't match, unless the query names its partitions
     * @param ranges sorted and without overlaps
     * @param nowInSec the time of the query, at which values can have expired
     * @param work of the page on this node
     */
    public final FilteredKeys filteredKeys(JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges, long nowInSec, SearchLimit work)
    {
        return filteredKeys(expression, ranges, null, nowInSec, work);
    }

    /**
     * @param replicated as for {@link #statistics}
     */
    public abstract FilteredKeys filteredKeys(JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges, @Nullable ReplicatedRanges replicated, long nowInSec, SearchLimit work);

    /**
     * @param ranked from a paging state, with the hashes of the words that were chosen for a pattern
     * @param partitions as for {@link #statistics}
     * @param replicated as for {@link #statistics}
     * @return the words of this replica that have them, whatever the token ranges of the query are
     */
    public abstract ChosenWords chosenWords(RankedText ranked, @Nullable List<AbstractBounds<PartitionPosition>> partitions, @Nullable ReplicatedRanges replicated, SearchLimit work);

    public final TextStatistics statistics(TextQuery query, @Nullable List<AbstractBounds<PartitionPosition>> partitions, @Nullable ReplicatedRanges replicated, SearchLimit work)
    {
        return statistics(query, partitions, replicated, false, work);
    }

    /**
     * @param partitions that the query names, sorted and without overlaps, whose rows count alone. Words that only others have aren't in the answer, and don't
     * cut the walk through those of a pattern short. {@code null} for all rows
     * @param replicated the token ranges that the coordinator asks for, {@code null} for all. SSTables outside of them are left out
     * @param isForCount as of {@link TextStatistics#of}
     * @return what this replica has for the weights of the words, whatever the token ranges of the query are
     */
    public abstract TextStatistics statistics(TextQuery query, @Nullable List<AbstractBounds<PartitionPosition>> partitions, @Nullable ReplicatedRanges replicated, boolean isForCount, SearchLimit work);

    /**
     * The same for all rows and a query that {@link TextQuery#hasStoredCounts}, with only the most frequent words.
     */
    public TextStatistics statisticsOfStart(TextQuery query, @Nullable ReplicatedRanges replicated, SearchLimit work)
    {
        return statistics(query, null, replicated, work);
    }

    /**
     * @param path in the form of {@link EscapedPaths}
     */
    public boolean hasPatternPath(String path)
    {
        return patternPaths.contains(path);
    }

    /**
     * @return {@code null} for an index of whole rows
     */
    @Nullable
    public ColumnMetadata column()
    {
        return column;
    }

    /**
     * @return whether it has all rows of the table
     */
    public boolean isBuilt()
    {
        return baseCfs.indexManager.isIndexQueryable(this);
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
        return new JsonExpression(table, metadata, value, column, documents, idType, textPaths);
    }

    /**
     * A row has all columns, but a search needs only those that it names.
     */
    @Override
    public boolean restrictsColumnsByValue()
    {
        return documents.areMerged();
    }

    @Override
    public boolean isFilterOfOrdering(Ordering.Expression ordering)
    {
        if (!ordering.hasNonClusteredOrdering())
            return false;
        if (!(ordering instanceof Ordering.Ann))
            throw new InvalidRequestException("A query on a JSON index can only have ORDER BY with ANN OF a vector. For another order use \"sort\" in the expression");
        VectorColumn.column(baseCfs.metadata(), ordering.getColumn().name.toString());
        return true;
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
            validateVector(sort, command.limits());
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

    private static void validateVector(SortOrder sort, DataLimits limits)
    {
        if (limits.count() > MAX_VECTOR_LIMIT)
            throw new InvalidRequestException("A vector search needs a LIMIT of at most " + MAX_VECTOR_LIMIT);
        if (sort.candidates() > 0 && sort.candidates() < limits.count())
            throw new InvalidRequestException("The query has a LIMIT of " + limits.count() + " and needs at least as many candidates, not " + sort.candidates());
    }

    /**
     * Each row of a table with clustering columns is one of the answer, and all rows of its partition are searched.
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
        else if (!command.dataRange().selectsAllPartition())
            clause = "a restriction of the clustering columns";
        if (clause != null)
            throw new InvalidRequestException("A query on the JSON index of a table with clustering columns can't have " + clause);
        if (expression(command).query().usesId())
            throw new InvalidRequestException("The path " + SpecialNames.ID + " can't be used on a table with clustering columns. Name the partitions with = or IN instead");
    }

    private static void validateRestrictions(ReadCommand command)
    {
        // rows are found by their documents alone: another replica could have the other column that makes a row match
        if (command.rowFilter().root.size() > (command.rowFilter().hasANN() ? 2 : 1))
            throw new InvalidRequestException(DocumentSearch.OTHER_RESTRICTION);
        if (command.metadata().comparator.size() > 0)
            validateClauses(command);
    }

    /**
     * Refuses the deletions of ranges whose bounds have no place among the rows, for the same reason as {@link StorageAttachedIndex#validateClusterings} rows.
     */
    private void validateRanges(PartitionUpdate update)
    {
        if (!update.deletionInfo().hasRanges())
            return;
        ClusteringComparator comparator = update.metadata().comparator;
        for (Iterator<RangeTombstone> ranges = update.deletionInfo().rangeIterator(false); ranges.hasNext(); )
        {
            Slice range = ranges.next().deletedSlice();
            if (TypeUtil.hasEmptyFieldEncodedAsNull(comparator, range.start()) || TypeUtil.hasEmptyFieldEncodedAsNull(comparator, range.end()))
                throw new InvalidRequestException(String.format(EMPTY_FIELD_IN_BOUND_ERROR, metadata.name));
        }
    }

    @Override
    public void validate(PartitionUpdate update, ClientState state)
    {
        StorageAttachedIndex.validateClusterings(update, metadata.name);
        validateRanges(update);
        // without clusterings that is all, and to go through the rows takes time
        if (update.metadata().comparator.size() == 0 && !documents.canBeInvalid(update, minBytesToCount))
            return;
        DocumentLimits limits = settings.documentLimits(update.metadata().keyspace).with(maxMembers, maxArrayElements, maxValues);
        for (Row row : update.rows())
        {
            RowDocument document = documents.documentOf(update.partitionKey(), row);
            if (document != null && !document.isDeletion())
                documents.validate(document, limits, setOfPatternPaths, textPaths(), minBytesToCount);
        }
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
        return documents.reads(column);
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
        if (!supportsExpression(filter.customExpression))
            return null;
        for (RowFilter.Expression expression : filter.root().expressions())
        {
            if (expression.operator() != Operator.ANN)
                continue;
            StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(baseCfs);
            if (group == null || !baseCfs.indexManager.isSaiIndexed(expression, filter.indexHints))
            {
                // that of an ORDER BY was there when the statement was prepared
                String order = ((JsonExpression) filter.customExpression).isOrdered() ? "A vector search" : "An ORDER BY with ANN OF";
                throw new InvalidRequestException(order + " needs a StorageAttachedIndex on the column " + expression.column().name + " that the query can use");
            }
            return group.queryPlanFor(filter);
        }
        return new JsonQueryPlan(filter);
    }

    /** An empty answer asks the coordinator to read these ranges. */
    public OptionalLong countRanges(PartitionRangeReadCommand command, List<AbstractBounds<PartitionPosition>> ranges, PageLimit work)
    {
        return OptionalLong.empty();
    }

    protected OptionalLong tryCount(PartitionRangeReadCommand command, @Nullable ReadExecutionController local,
                                    @Nullable ConsistencyLevel consistency, Dispatcher.RequestTime requestTime,
                                    ToLongFunction<PartitionRangeReadCommand> read)
    {
        return OptionalLong.empty();
    }

    private static boolean hasOwnPager(JsonExpression expression)
    {
        return expression.isOrdered() || expression.tracksTotal();
    }

    private final class JsonQueryPlan extends SingletonIndexQueryPlan implements CountingQueryPlan
    {
        private JsonQueryPlan(RowFilter filter)
        {
            super(AbstractJsonIndex.this, filter);
        }

        @Override
        public OptionalLong tryCount(PartitionRangeReadCommand command, @Nullable ReadExecutionController local,
                                    @Nullable ConsistencyLevel consistency, Dispatcher.RequestTime requestTime,
                                    ToLongFunction<PartitionRangeReadCommand> read)
        {
            return AbstractJsonIndex.this.tryCount(command, local, consistency, requestTime, read);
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
         * A search with an order or with the number of all matches has a pager of its own.
         */
        @Override
        public boolean supportsMultiRangeReadCommand()
        {
            return !hasOwnPager((JsonExpression) postIndexQueryFilter().customExpression);
        }

        @Override
        public Searcher searcherFor(ReadCommand command)
        {
            return command instanceof SortedReadCommand ? new JsonSortedSearcher(AbstractJsonIndex.this, (SortedReadCommand) command) : super.searcherFor(command);
        }

        @Override
        public SortedOrder sortedOrder()
        {
            return new JsonOrder((JsonExpression) postIndexQueryFilter().customExpression);
        }

        @Override
        public SortedOrder sortedOrder(DataInputPlus in) throws IOException
        {
            return JsonOrder.deserialize((JsonExpression) postIndexQueryFilter().customExpression, in);
        }

        @Override
        public QueryPager pagerFor(PartitionRangeReadCommand command, @Nullable PagingState state)
        {
            return hasOwnPager(expression(command)) ? new JsonSortedPager(command, state) : null;
        }

        @Override
        public QueryPager pagerFor(SinglePartitionReadCommand.Group group, @Nullable PagingState state)
        {
            return hasOwnPager(expression(group.queries.get(0))) ? new JsonSortedPager(group, state) : null;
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

    /**
     * Called for the rows that a request before a search has read from the table.
     */
    public void onRowsFetched(long rows)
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
