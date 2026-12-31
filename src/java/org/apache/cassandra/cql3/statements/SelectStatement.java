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
package org.apache.cassandra.cql3.statements;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import org.apache.commons.lang3.builder.ToStringBuilder;
import org.apache.commons.lang3.builder.ToStringStyle;
import com.google.common.math.IntMath;

import org.apache.cassandra.cql3.Ordering;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.audit.AuditLogContext;
import org.apache.cassandra.audit.AuditLogEntryType;
import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.EncodedRows;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QualifiedName;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.Relation;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.cql3.SystemKeyspacesFiltering;
import org.apache.cassandra.cql3.Term;
import org.apache.cassandra.cql3.VariableSpecifications;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.cql3.facets.Facet;
import org.apache.cassandra.cql3.facets.FacetValueCounter;
import org.apache.cassandra.cql3.facets.Facets;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.cql3.restrictions.CustomIndexExpression;
import org.apache.cassandra.cql3.restrictions.DocumentSearch;
import org.apache.cassandra.cql3.restrictions.ExternalRestriction;
import org.apache.cassandra.cql3.restrictions.IndexRestrictions;
import org.apache.cassandra.cql3.restrictions.Restrictions;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.db.guardrails.GuardrailsConfigProvider;
import org.apache.cassandra.cql3.selection.SortedRowsBuilder;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.sensors.SensorsCustomParams;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.cql3.selection.RawSelector;
import org.apache.cassandra.cql3.selection.ResultSetBuilder;
import org.apache.cassandra.cql3.selection.Selectable;
import org.apache.cassandra.cql3.selection.Selectable.WithFunction;
import org.apache.cassandra.cql3.selection.Selection;
import org.apache.cassandra.cql3.selection.Selection.Selectors;
import org.apache.cassandra.cql3.selection.Selector;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.PartitionRangeReadQuery;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.SinglePartitionReadQuery;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.aggregation.AggregationSpecification;
import org.apache.cassandra.db.aggregation.GroupMaker;
import org.apache.cassandra.db.filter.BM25Options;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.db.view.View;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadSizeAbortException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.RequestValidationException;
import org.apache.cassandra.exceptions.UnauthorizedException;
import org.apache.cassandra.gms.DataStaxFeatureSupport;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.sai.analyzer.PhraseQuery;
import org.apache.cassandra.index.sai.plan.FacetIndexCount;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.ClientRequestSizeMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.pager.AggregationQueryPager;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.pager.QueryPager;
import org.apache.cassandra.service.pager.SortedPagingState;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.trie.TrieNativeReadExecutor;
import org.apache.cassandra.service.reads.trie.TrieReadPlan;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;

import static java.lang.String.format;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkNotNull;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkNull;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;
import static org.apache.cassandra.db.filter.DataLimits.NO_LIMIT;
import static org.apache.cassandra.index.sai.disk.v1.IndexWriterConfig.MAX_TOP_K;
import static org.apache.cassandra.utils.ByteBufferUtil.UNSET_BYTE_BUFFER;

/**
 * Encapsulates a completely parsed SELECT query, including the target
 * column family, expression, result count, and ordering clause.
 * </p>
 * A number of public methods here are only used internally. However,
 * many of these are made accessible for the benefit of custom
 * QueryHandler implementations, so before reducing their accessibility
 * due consideration should be given.
 * <p>
 * Note that select statements can be accessed by multiple threads, so we cannot rely on mutable attributes.
 */
@ThreadSafe
public class SelectStatement implements CQLStatement.SingleKeyspaceCqlStatement
{
    private static final Logger logger = LoggerFactory.getLogger(SelectStatement.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(SelectStatement.logger, 1, TimeUnit.MINUTES);
    public static final String USAGE_WARNING_PAGE_WEIGHT = "Applied page weight limit of ";
    public static final String TOPK_AGGREGATION_ERROR = "Top-K queries can not be run with aggregation";
    public static final String ORDER_BY_WITH_INDEX_MESSAGE = "ORDER BY with 2ndary indexes is not supported.";
    public static final String TOPK_CONSISTENCY_LEVEL_ERROR = "Top-K queries can only be run with consistency level ONE/LOCAL_ONE. Consistency level %s was used.";
    public static final String TOPK_CONSISTENCY_LEVEL_WARNING = "Top-K queries can only be run with consistency level ONE " +
                                                                "/ LOCAL_ONE / NODE_LOCAL. Consistency level %s was requested. " +
                                                                "Downgrading the consistency level to %s.";
    public static final String SERIAL_INDEX_SEARCH_ERROR = "Searches with a JSON index of rows can't be run with consistency level %s";
    public static final String TOPK_OFFSET_ERROR = "Top-K queries cannot be run with an offset. Offset was set to %d.";
    public static final String GROUP_BY_FUNCTION_PEER_VERSION_ERROR = "GROUP BY functions aren't supported while the query can contact nodes on a " +
                                                                      "messaging version before 5.0: nodes %s may run DataStax 4.0, which can't read them";

    public static final String FACET_BY_PROTOCOL_VERSION_ERROR = "FACET BY needs native protocol v4 or later, as the custom payload of the response " +
                                                                 "has the counts. SELECT FACET(...) returns them as rows.";

    public static final String FACET_BY_NONDETERMINISTIC_FUNCTION_ERROR = "FACET BY is not supported with the function %s in the WHERE clause or a BM25 search, " +
                                                                          "as the reads of the rows and of the facets can get different values from it. " +
                                                                          "Bind its value instead.";

    public static final String FACET_BY_BM25_PHRASE_ERROR = "FACET BY is not supported with a BM25 search of a value that starts with a double quote on an " +
                                                            "index with positions, as its facets would only count the rows with the phrase.";

    public static final String FACET_BY_DISJUNCTIVE_BM25_ERROR = "FACET BY is not supported with the operator OR or a minimum_should_match in " +
                                                                 "bm25_options, as its facets only count the rows with all the terms.";

    public static final String FACET_BY_PATTERN_BM25_ERROR = "FACET BY is not supported with fuzziness or prefix in " +
                                                             "bm25_options, as its facets only count the rows with the exact terms.";

    public static final String FACET_BY_MULTI_COLUMN_BM25_ERROR = "FACET BY is not supported with multi-column BM25 ordering";

    private static final int NO_OFFSET = -1; // sentinel value meaning no offset has been explicitly requested

    private final String rawCQLStatement;
    public final VariableSpecifications bindVariables;
    public final TableMetadata table;
    public final Parameters parameters;
    private final Selection selection;
    private final Term limit;
    private final Term perPartitionLimit;
    private final Term offset;
    private final SelectOptions selectOptions;

    private final StatementRestrictions restrictions;

    private final boolean isReversed;

    /**
     * The {@code Factory} used to create the {@code AggregationSpecification}.
     */
    private final AggregationSpecification.Factory aggregationSpecFactory;

    /**
     * The comparator used to orders results when multiple keys are selected (using IN).
     */
    private final ColumnComparator<List<ByteBuffer>> orderingComparator;

    /**
     * The facets that the statement counts and returns instead of rows, or {@code null}. The selection has their columns.
     */
    @Nullable
    private final Facets facets;

    /**
     * The statement that counts the facets of the rows of this one, or {@code null} if it has none.
     */
    @Nullable
    private final SelectStatement facetStatement;

    // Used by forSelection below
    private static final Parameters defaultParameters = new Parameters(Collections.emptyList(),
                                                                       Collections.emptyList(),
                                                                       false,
                                                                       false,
                                                                       false);

    public SelectStatement(String queryString,
                           TableMetadata table,
                           VariableSpecifications bindVariables,
                           Parameters parameters,
                           Selection selection,
                           StatementRestrictions restrictions,
                           boolean isReversed,
                           AggregationSpecification.Factory aggregationSpecFactory,
                           ColumnComparator<List<ByteBuffer>> orderingComparator,
                           Term limit,
                           Term perPartitionLimit,
                           Term offset,
                           SelectOptions selectOptions)
    {
        this(queryString, table, bindVariables, parameters, selection, restrictions, isReversed, aggregationSpecFactory,
             orderingComparator, limit, perPartitionLimit, offset, selectOptions, null, null);
    }

    private SelectStatement(String queryString,
                            TableMetadata table,
                            VariableSpecifications bindVariables,
                            Parameters parameters,
                            Selection selection,
                            StatementRestrictions restrictions,
                            boolean isReversed,
                            AggregationSpecification.Factory aggregationSpecFactory,
                            ColumnComparator<List<ByteBuffer>> orderingComparator,
                            Term limit,
                            Term perPartitionLimit,
                            Term offset,
                            SelectOptions selectOptions,
                            @Nullable Facets facets,
                            @Nullable SelectStatement facetStatement)
    {
        this.rawCQLStatement = queryString;
        this.table = table;
        this.bindVariables = bindVariables;
        this.selection = selection;
        this.restrictions = restrictions;
        this.isReversed = isReversed;
        this.aggregationSpecFactory = aggregationSpecFactory;
        this.orderingComparator = orderingComparator;
        this.parameters = parameters;
        this.limit = limit;
        this.perPartitionLimit = perPartitionLimit;
        this.offset = offset;
        this.selectOptions = selectOptions;
        this.facets = facets;
        this.facetStatement = facetStatement;
    }

    @Override
    public String getRawCQLStatement()
    {
        return rawCQLStatement;
    }

    @Override
    public List<ColumnSpecification> getBindVariables()
    {
        return bindVariables.getBindVariables();
    }

    @Override
    public short[] getPartitionKeyBindVariableIndexes()
    {
        // Markers in a disjunction do not identify a routing key.
        if (restrictions.hasRestrictionUnderOr(ColumnMetadata.Kind.PARTITION_KEY))
            return null;
        return bindVariables.getPartitionKeyBindVariableIndexes(table);
    }

    @Override
    public Iterable<Function> getFunctions()
    {
        List<Function> functions = new ArrayList<>();
        addFunctionsTo(functions);
        return functions;
    }

    private void addFunctionsTo(List<Function> functions)
    {
        selection.addFunctionsTo(functions);
        restrictions.addFunctionsTo(functions);

        if (aggregationSpecFactory != null)
            aggregationSpecFactory.addFunctionsTo(functions);

        if (limit != null)
            limit.addFunctionsTo(functions);

        if (perPartitionLimit != null)
            perPartitionLimit.addFunctionsTo(functions);

        if (facets != null)
            facets.addFunctionsTo(functions);

        if (facetStatement != null)
            facetStatement.addFunctionsTo(functions);
    }

    /**
     * The columns to fetch internally for this SELECT statement (which can be more than the one selected by the
     * user as it also include any restricted column in particular).
     */
    public ColumnFilter queriedColumns()
    {
        return selection.newSelectors(QueryOptions.DEFAULT).getColumnFilter();
    }

    // Creates a simple select based on the given selection.
    // Note that the results select statement should not be used for actual queries, but only for processing already
    // queried data through processColumnFamily.
    static SelectStatement forSelection(TableMetadata table, Selection selection)
    {
        return new SelectStatement(null,
                                   table,
                                   VariableSpecifications.empty(),
                                   defaultParameters,
                                   selection,
                                   StatementRestrictions.empty(table),
                                   false,
                                   null,
                                   null,
                                   null,
                                   null,
                                   null,
                                   SelectOptions.EMPTY);
    }

    public ResultSet.ResultMetadata getResultMetadata()
    {
        return facets == null ? selection.getResultMetadata() : facets.getResultMetadata();
    }

    public void authorize(ClientState state) throws InvalidRequestException, UnauthorizedException
    {
        if (table.isView())
        {
            TableMetadataRef baseTable = View.findBaseTable(keyspace(), table());
            if (baseTable != null)
                state.ensureTablePermission(baseTable, Permission.SELECT);
        }
        else
        {
            state.ensureTablePermission(table, Permission.SELECT);
        }

        for (Function function : getFunctions())
            state.ensurePermission(Permission.EXECUTE, function);

        if (facets != null)
            authorizeFacets(state);
        if (facetStatement != null)
            facetStatement.authorizeFacets(state);

        if (!state.hasTablePermission(table, Permission.UNMASK) &&
            !state.hasTablePermission(table, Permission.SELECT_MASKED))
        {
            List<ColumnMetadata> queriedMaskedColumns = table.columns()
                                                             .stream()
                                                             .filter(ColumnMetadata::isMasked)
                                                             .filter(c -> restrictions.isRestricted(c) || isGroupedByFunctionOf(c))
                                                             .collect(Collectors.toList());

            checkNoMaskedColumns(state, queriedMaskedColumns);
        }

        ColumnMetadata scoreColumn = selection.scoreColumn();
        if (scoreColumn != null && scoreColumn.sythenticSourceColumn != null)
        {
            List<ColumnMetadata> multiColumns = restrictions.multiColumnBm25Columns();
            if (multiColumns != null)
            {
                for (int i = 0; i < multiColumns.size(); i++)
                    authorizeScore(state, multiColumns.get(i));
            }
            else
            {
                authorizeScore(state, table.getColumn(scoreColumn.sythenticSourceColumn));
            }
        }
    }

    /**
     * The scores for some chosen vectors or terms give the value of the ordered column, which only users with UNMASK can
     * see. If masking is disabled, all users see the values anyway.
     */
    private void authorizeScore(ClientState state, ColumnMetadata column)
    {
        if (column == null || !column.isMasked() || !DatabaseDescriptor.getDynamicDataMaskingEnabled())
            return;

        if (!state.hasTablePermission(table, Permission.UNMASK))
            throw new UnauthorizedException(format("User %s has no UNMASK permission on table %s.%s, " +
                                                   "cannot select the score of masked column %s",
                                                   state.getUser().getName(), keyspace(), table(), column.name));
    }

    private void checkNoMaskedColumns(ClientState state, List<ColumnMetadata> queriedMaskedColumns)
    {
        if (!queriedMaskedColumns.isEmpty())
            throw new UnauthorizedException(format("User %s has no UNMASK nor SELECT_MASKED permission on table %s.%s, " +
                                                   "cannot query masked columns %s",
                                                   state.getUser().getName(), keyspace(), table(), queriedMaskedColumns));
    }

    /**
     * Only the value of a custom expression, which can be a bind variable, tells whether it restricts columns that its index doesn't depend on.
     */
    private void authorizeCustomExpressions(RowFilter filter, ClientState state)
    {
        if (filter.customExpression == null || !table.hasMaskedColumns()
            || state.hasTablePermission(table, Permission.UNMASK) || state.hasTablePermission(table, Permission.SELECT_MASKED))
            return;

        List<ColumnMetadata> maskedColumns = new ArrayList<>();
        for (ColumnMetadata column : table.columns())
        {
            if (!column.isMasked())
                continue;
            boolean isRestricted = false;
            for (RowFilter.Expression expression : filter.expressions())
                isRestricted |= expression.isCustom() && ((RowFilter.CustomExpression) expression).restricts(column);
            if (isRestricted)
                maskedColumns.add(column);
        }
        checkNoMaskedColumns(state, maskedColumns);
    }

    /**
     * The start time of a function such as floor can be used to find the values of the column, as a restriction can.
     * If masking is disabled, all users see the values anyway.
     */
    private boolean isGroupedByFunctionOf(ColumnMetadata column)
    {
        return DatabaseDescriptor.getDynamicDataMaskingEnabled()
               && aggregationSpecFactory != null
               && aggregationSpecFactory.usesFunctionOf(column);
    }

    /**
     * The buckets of a facet have the values of its column, which only users with UNMASK can see. If masking is
     * disabled, all users see the values anyway.
     */
    private void authorizeFacets(ClientState state)
    {
        if (!DatabaseDescriptor.getDynamicDataMaskingEnabled() || state.hasTablePermission(table, Permission.UNMASK))
            return;

        for (ColumnMetadata column : facets.columns())
        {
            if (column.isMasked())
                throw new UnauthorizedException(format("User %s has no UNMASK permission on table %s.%s, " +
                                                       "cannot count masked column %s in a facet",
                                                       state.getUser().getName(), keyspace(), table(), column.name));
        }
    }

    @Override
    public void validate(ClientState state) throws InvalidRequestException
    {
        if (parameters.allowFiltering && !SchemaConstants.isSystemKeyspace(table.keyspace))
            Guardrails.allowFilteringEnabled.ensureEnabled(state);
    }

    /**
     * Adds the specified restrictions to the index restrictions.
     *
     * @param indexRestrictions the index restrictions to add
     * @return a new {@code SelectStatement} instance with the added index restrictions
     */
    @SuppressWarnings("unused") // this is used by DSE and CNDB to add authorization restrictions
    public SelectStatement addIndexRestrictions(Restrictions indexRestrictions)
    {
        return new SelectStatement(rawCQLStatement,
                                   table,
                                   bindVariables,
                                   parameters,
                                   selection,
                                   restrictions.addIndexRestrictions(indexRestrictions),
                                   isReversed,
                                   aggregationSpecFactory,
                                   orderingComparator,
                                   limit,
                                   perPartitionLimit,
                                   offset,
                                   selectOptions,
                                   facets,
                                   facetStatement == null ? null : facetStatement.addIndexRestrictions(indexRestrictions));
    }

    /**
     * Adds the specified external restrictions to the index restrictions.
     *
     * @param indexRestrictions the index restrictions to add
     * @return a new {@code SelectStatement} instance with the added index restrictions
     */
    public SelectStatement addIndexRestrictions(Iterable<ExternalRestriction> indexRestrictions)
    {
        return new SelectStatement(rawCQLStatement,
                                   table,
                                   bindVariables,
                                   parameters,
                                   selection,
                                   restrictions.addExternalRestrictions(indexRestrictions),
                                   isReversed,
                                   aggregationSpecFactory,
                                   orderingComparator,
                                   limit,
                                   perPartitionLimit,
                                   offset,
                                   selectOptions,
                                   facets,
                                   facetStatement == null ? null : facetStatement.addIndexRestrictions(indexRestrictions));
    }

    private void validateQueryOptions(QueryState queryState, QueryOptions options)
    {
        if (SchemaConstants.isUserKeyspace(table.keyspace))
            Guardrails.readConsistencyLevels.guard(EnumSet.of(options.getConsistency()), queryState.getClientState());
    }

    /**
     * Returns whether the paging can be skipped based on the user limits and the page size - that is, if the user limit
     * is provided and is lower than the page size, it means that we will only return at most one page and thus paging
     * is unnecessary in this case. That applies to the page size defined in rows - if the page size is defined in bytes
     * we cannot say anything about the relation beteween the user rows limit and the page size.
     * <p>
     * A query with a paging state goes on after the page before, which can have been smaller than this one, so its paging
     * isn't skipped.
     */
    private boolean canSkipPaging(DataLimits userLimits, PageSize pageSize, @Nullable PagingState pagingState, boolean topK)
    {
        if (topK)
            return true;
        return pagingState == null &&
               (!pageSize.isDefined() ||
                pageSize.getUnit() == PageSize.PageUnit.ROWS && !pageSize.isCompleted(userLimits.count(), PageSize.PageUnit.ROWS));
    }

    private boolean canSkipPaging(ReadQuery query, PageSize pageSize, int userOffset, @Nullable AggregationSpecification aggregationSpec, QueryOptions options, ClientState state)
    {
        return aggregationSpec == null && canSkipPaging(query.limits(), pageSize, options.getPagingState(), query.isTopK())
               || needsSinglePage(query, userOffset, aggregationSpec, options, state);
    }

    @Override
    public ResultMessage.Rows execute(QueryState state, QueryOptions options, Dispatcher.RequestTime requestTime)
    {
        return hasFacetsToCount(state, options) ? executeWithFacets(state, options, requestTime)
                                                : (ResultMessage.Rows) executeInternal(state, options, null, requestTime, false, null);
    }

    /// Executes this `SELECT` for a native protocol client. If an upfront [TrieReadPlan.NativePlan] is eligible, the result
    /// is encoded directly from the read responses, as [ResultMessage.TrieRows] when the connection negotiated trie format.
    public ResultMessage<?> executeForClient(QueryState state, QueryOptions options, Dispatcher.RequestTime requestTime)
    {
        return hasFacetsToCount(state, options) ? executeWithFacets(state, options, requestTime)
                                                : executeInternal(state, options, null, requestTime, true, null);
    }

    /**
     * The facets are the same for all the pages of a result, so only the first one has them.
     */
    private boolean hasFacetsToCount(QueryState state, QueryOptions options)
    {
        if (facetStatement == null)
            return false;

        checkTrue(state.getClientState().isInternal || options.getProtocolVersion().isGreaterOrEqualTo(ProtocolVersion.V4),
                  FACET_BY_PROTOCOL_VERSION_ERROR);
        return options.getPagingState() == null;
    }

    private ResultMessage.Rows executeWithFacets(QueryState state, QueryOptions options, Dispatcher.RequestTime requestTime)
    {
        // an ordering by an index lowers the consistency level of the options, while the facets keep the requested one
        QueryOptions facetOptions = facetOptions(state, options);
        Facets.Counts facetCounts = facetStatement.facets.newCounts(facetOptions, state.getClientState());
        ResultMessage.Rows rows = (ResultMessage.Rows) executeInternal(state, options, null, requestTime, false, facetCounts);
        // a read of nothing has no sensors of its own
        RequestTracker.instance.set(null);
        addFacets(rows, (ResultMessage.Rows) facetStatement.executeInternal(state, facetOptions, null, requestTime, false, facetCounts));
        return rows;
    }

    private static QueryOptions facetOptions(QueryState state, QueryOptions options)
    {
        return QueryOptions.create(options.getConsistency(),
                                   options.getValues(),
                                   options.skipMetadata(),
                                   PageSize.NONE,
                                   null,
                                   options.getSerialConsistency(state),
                                   options.getProtocolVersion(),
                                   options.getKeyspace(),
                                   options.getTimestamp(state),
                                   options.getNowInSeconds(state));
    }

    private static void addFacets(ResultMessage.Rows rows, ResultMessage.Rows facets)
    {
        SensorsCustomParams.addSensorsOfResponse(rows, facets);
        Map<String, ByteBuffer> customPayload = rows.getCustomPayload() == null ? new HashMap<>() : new HashMap<>(rows.getCustomPayload());
        customPayload.put(Facets.PAYLOAD_KEY, facets.result.rows.get(0).get(0));
        rows.setCustomPayload(customPayload);
    }

    /**
     * Common implementation of {@link #execute(QueryState, QueryOptions, Dispatcher.RequestTime)} and
     * {@link #executeWithReadQuery(QueryState, QueryOptions, ReadQuery, Dispatcher.RequestTime)}: the two differ
     * only in where the {@link ReadQuery} to read comes from.
     *
     * @param externalQuery the caller-supplied query to read, or {@code null} to build one from this statement's
     *                      own restrictions with {@code getQuery(...)}
     */
    private ResultMessage.Rows execute(QueryState state,
                                       QueryOptions options,
                                       @Nullable ReadQuery externalQuery,
                                       Dispatcher.RequestTime requestTime)
    {
        return (ResultMessage.Rows) executeInternal(state, options, externalQuery, requestTime, false, null);
    }

    /**
     * @param facetCounts the bound facets of a request with FACET BY, for each of its two reads. The read of the rows
     *                    guards its filters together with theirs, and that of the facets counts with them.
     */
    private ResultMessage<?> executeInternal(QueryState state,
                                             QueryOptions options,
                                             @Nullable ReadQuery externalQuery,
                                             Dispatcher.RequestTime requestTime,
                                             boolean forClient,
                                             @Nullable Facets.Counts facetCounts)
    {
        checkNotNull(options.getConsistency(), "Invalid empty consistency level");

        options.getConsistency().validateForRead();
        validateQueryOptions(state, options);

        long nowInSec = options.getNowInSeconds(state);
        int userLimit = getLimit(options);
        int userPerPartitionLimit = getPerPartitionLimit(options);
        int userOffset = getOffset(options);
        PageSize pageSize = options.getPageSize();
        boolean unmask = !table.hasMaskedColumns() || state.getClientState().hasTablePermission(table, Permission.UNMASK);

        Selectors selectors = selection.newSelectors(options);
        AggregationSpecification aggregationSpec = getAggregationSpec(options);
        ReadQuery query;
        if (externalQuery == null)
        {
            query = getQuery(options, state.getClientState(), selectors.getColumnFilter(),
                             nowInSec, userLimit, userPerPartitionLimit, userOffset, aggregationSpec, facetCounts);
        }
        else
        {
            // getQuery(...) validates the query it builds before returning it; do the same for the supplied one.
            query = externalQuery;
            checkOrderingWithoutIndex(query);
            query.validateSelectOptions(selectOptions.bind(options), state.getClientState(), options.getConsistency());
            checkGroupByFunctionPeers(query, options.getConsistency());
            query.maybeValidateIndexes();
        }
        // getQuery can lower it
        ConsistencyLevel cl = options.getConsistency();

        if (options.isReadThresholdsEnabled())
            query.trackWarnings();

        // the native read doesn't apply the page weight
        boolean isPageWeightLimited = query.isTopK() && getPageWeightLimit(state.getClientState()) != NO_LIMIT;
        if (forClient && externalQuery == null && aggregationSpec == null && !isPageWeightLimited)
        {
            TrieReadPlan.NativePlan nativePlan = TrieReadPlan.planNativeRead(table,
                                                                             selection,
                                                                             selectors,
                                                                             restrictions,
                                                                             query,
                                                                             needsPostQueryOrdering(),
                                                                             state,
                                                                             options,
                                                                             userLimit,
                                                                             userPerPartitionLimit,
                                                                             userOffset != NO_OFFSET);
            if (nativePlan != null)
            {
                ResultMessage<?> result = TrieNativeReadExecutor.execute(nativePlan, requestTime);
                if (result instanceof ResultMessage.Rows)
                    checkReadSize(((ResultMessage.Rows) result).result, options);
                if (result != null)
                {
                    addSensors(result, options);
                    return result;
                }
            }
        }

        if (forClient && externalQuery == null && aggregationSpec == AggregationSpecification.AGGREGATE_EVERYTHING
            && userOffset == NO_OFFSET && selection.isRowCount())
        {
            TrieReadPlan.NativePlan countPlan = TrieReadPlan.planCount(table, selection, restrictions, query, state, options);
            ResultMessage.Rows count = countPlan == null ? null : (ResultMessage.Rows) TrieNativeReadExecutor.execute(countPlan, requestTime);
            if (count != null)
            {
                addSensors(count, options);
                ClientRequestSizeMetrics.recordReadResponseMetrics(count, restrictions, selection);
                return count;
            }
        }

        ResultMessage.Rows rows;

        if (query.limits().isGroupByLimit() && pageSize != null && pageSize.isDefined() && pageSize.getUnit() == PageSize.PageUnit.BYTES)
            throw new InvalidRequestException("Paging in bytes cannot be specified for aggregation queries");

        try
        {
            rows = executeQuery(query, cl, state, options, selectors, pageSize, nowInSec, userLimit, userOffset,
                                aggregationSpec, requestTime, unmask, facetCounts);
        }
        catch (ReadFailureException e)
        {
            // Nodes below DS 10 refuse a filter that the coordinator made strict when it didn't know of them yet (see
            // RowFilter#relaxableForPeersBelowDS10). Read again from the same paging state, with a row filter built as
            // if those nodes were known.
            ReadQuery retry = externalQuery == null
                              ? withRelaxableRowFilter(query, options, state.getClientState())
                              : null;
            if (retry == null)
                throw e;

            Tracing.trace("Reading again with a row filter that replicas can relax, as nodes below DS 10 refused it");
            // drop the replica warnings of the refused read; its selectors are replaced below
            CoordinatorWarnings.clearState();
            if (options.isReadThresholdsEnabled())
                retry.trackWarnings();
            rows = executeQuery(retry, cl, state, options, selection.newSelectors(options), pageSize, nowInSec,
                                userLimit, userOffset, getAggregationSpec(options), requestTime, unmask,
                                facets == null ? null : facets.newCounts(options, state.getClientState()));
        }

        if (!SchemaConstants.isSystemKeyspace(table.keyspace))
            ClientRequestSizeMetrics.recordReadResponseMetrics(rows, restrictions, selection);

        return rows;
    }

    private ResultMessage.Rows executeQuery(ReadQuery query,
                                            ConsistencyLevel cl,
                                            QueryState state,
                                            QueryOptions options,
                                            Selectors selectors,
                                            PageSize pageSize,
                                            long nowInSec,
                                            int userLimit,
                                            int userOffset,
                                            AggregationSpecification aggregationSpec,
                                            Dispatcher.RequestTime requestTime,
                                            boolean unmask,
                                            @Nullable Facets.Counts facetCounts)
    {
        if (canSkipPaging(query, pageSize, userOffset, aggregationSpec, options, state.getClientState()))
            return execute(query, options, state.getClientState(), selectors, nowInSec, userLimit, userOffset, null,
                           requestTime, unmask);

        QueryPager pager = getPager(query, options);
        return execute(state,
                       query,
                       Pager.forDistributedQuery(pager, cl, state.getClientState()),
                       options,
                       selectors,
                       pageSize,
                       nowInSec,
                       userLimit,
                       userOffset,
                       aggregationSpec,
                       requestTime,
                       unmask,
                       facetCounts);
    }

    /**
     * Returns the given read with a row filter that replicas can relax, if its filter was made strict and the read can
     * contact nodes below DS 10, or {@code null} otherwise. The new read may be filtered by SAI where the given one
     * wasn't, so its filter is checked for those nodes again (see {@link RowFilter#validateForPeers}).
     */
    @Nullable
    private ReadQuery withRelaxableRowFilter(ReadQuery query, QueryOptions options, ClientState state)
    {
        RowFilter rowFilter = query.rowFilter().relaxableForPeersBelowDS10(table.keyspace, options.getConsistency());
        if (rowFilter == null)
            return null;

        ReadQuery retry = getReadQuery(options, state, query.columnFilter(), rowFilter, query.limits(), query.nowInSec());
        rowFilter.validateForPeers(table.keyspace, options.getConsistency(), isFilteredBySAI(retry));
        return retry;
    }

    /**
     * Executes this {@code SELECT} against a caller-supplied {@link ReadQuery} instead of the one this
     * statement would build from its own {@code WHERE} restrictions, returning a single page of results.
     * <p>
     * This is the entry point for components that resolve <em>which</em> partitions to read (and in
     * <em>what order</em>) out of band — for example a custom {@link org.apache.cassandra.cql3.QueryHandler}
     * that obtains the matching primary keys from an external index and, in the desired order, assembles a
     * {@link org.apache.cassandra.db.SinglePartitionReadCommand.Group}. Result order is entirely the query's:
     * this method pages the supplied {@code query} through {@link #getPager(ReadQuery, QueryOptions)}, and a
     * {@link org.apache.cassandra.service.pager.MultiPartitionPager} yields partitions in the order of the
     * {@link org.apache.cassandra.db.SinglePartitionReadCommand.Group}'s commands — not token order — across
     * page boundaries.
     * <p>
     * Apart from substituting {@code query} for {@link #getQuery(QueryOptions, ClientState, ColumnFilter, long, int, int, int, AggregationSpecification)},
     * this runs the very same code as {@link #execute(QueryState, QueryOptions, Dispatcher.RequestTime)} — both
     * delegate to {@link #execute(QueryState, QueryOptions, ReadQuery, Dispatcher.RequestTime)}: consistency
     * validation, guardrails ({@link #validateQueryOptions}, {@code pageSize.guard}), the per-query validation
     * {@code getQuery} applies to the query it builds ({@link ReadQuery#validateSelectOptions(SelectOptions, ClientState, ConsistencyLevel)},
     * {@link ReadQuery#maybeValidateIndexes()}), read-threshold tracking
     * ({@link ReadQuery#trackWarnings()}), selection/projection, user {@code LIMIT}/{@code OFFSET}, aggregation,
     * dynamic-data masking, the single-shot fast path when paging can be skipped, read metrics/sensors, and page
     * continuation via {@link ResultSet.ResultMetadata#setHasMorePages}. Also, a read that a node below DS 10 refuses
     * fails, instead of being read again with a row filter that replicas can relax, as the filter is the caller's (see
     * {@link RowFilter#relaxableForPeersBelowDS10}).
     * <p>
     * Caller contract:
     * <ul>
     *   <li>{@code query} must read partitions of this statement's {@link #table}; build it with this
     *       statement's data limits and column filter (see {@link #getQuery(QueryOptions, long)}) so
     *       storage-level and result-level limits agree. Passing a query over a different table, or one whose
     *       shape disagrees with this statement's aggregation/selection, is undefined.</li>
     *   <li>Top-K queries are not supported through this entry point.</li>
     *   <li>When {@code system_keyspaces_filtering} restricts the reads of {@link #table} by the request's user,
     *       {@code query} must be built with the request's {@link ClientState} (see
     *       {@link #getQuery(QueryOptions, ClientState, ColumnFilter, long, int, int, int, AggregationSpecification)}),
     *       which adds the restriction; a query without the restriction is refused.</li>
     * </ul>
     * This method holds no state across calls and reads only immutable statement fields, so — like
     * {@link #execute(QueryState, QueryOptions, Dispatcher.RequestTime)} — it is safe to call concurrently on a
     * single shared (prepared) {@code SelectStatement} instance, one {@code query} per call. It relies on the
     * same request-scoped thread-locals as the normal read path ({@link ClientWarn},
     * {@link org.apache.cassandra.sensors.RequestTracker}), so callers must invoke it on a request thread that
     * has them set up (as the native-transport dispatch path does).
     */
    public ResultMessage.Rows executeWithReadQuery(QueryState state,
                                                   QueryOptions options,
                                                   ReadQuery query,
                                                   Dispatcher.RequestTime requestTime)
    {
        Objects.requireNonNull(query, "query");
        checkNotNull(options.getConsistency(), "Invalid empty consistency level");
        // Top-K needs the specific validation/CL-downgrade handling in getQuery, which this entry point bypasses.
        checkFalse(query.isTopK() || readsOneReplica(query.rowFilter()), "Top-K queries are not supported by executeWithReadQuery");
        checkSerialReads(query.rowFilter(), options.getConsistency());
        checkTrue(facetStatement == null, "FACET BY is not supported by executeWithReadQuery");
        checkFalse(SystemKeyspacesFiltering.filters(table, state.getClientState())
                   && !SystemKeyspacesFiltering.isRestricted(query.rowFilter()),
                   "executeWithReadQuery needs a query built with the request's ClientState: " +
                   "system_keyspaces_filtering restricts the reads of %s by its user", table);

        return execute(state, options, query, requestTime);
    }

    public AggregationSpecification getAggregationSpec(QueryOptions options)
    {
        return aggregationSpecFactory == null ? null : aggregationSpecFactory.newInstance(options);
    }

    public ReadQuery getQuery(QueryOptions options, long nowInSec) throws RequestValidationException
    {
        Selectors selectors = selection.newSelectors(options);
        return getQuery(options,
                        ClientState.forInternalCalls(),
                        selectors.getColumnFilter(),
                        nowInSec,
                        getLimit(options),
                        getPerPartitionLimit(options),
                        getOffset(options),
                        getAggregationSpec(options));
    }

    public ReadQuery getQuery(QueryOptions options,
                              ClientState state,
                              ColumnFilter columnFilter,
                              long nowInSec,
                              int userLimit,
                              int perPartitionLimit,
                              int userOffset,
                              AggregationSpecification aggregationSpec)
    {
        return getQuery(options, state, columnFilter, nowInSec, userLimit, perPartitionLimit, userOffset, aggregationSpec, null);
    }

    private boolean isPhrase(RowFilter.Expression expression, IndexRegistry indexRegistry)
    {
        return indexRegistry.getAnalyzerFor(expression.column(), Operator.ANALYZER_MATCHES, expression.getIndexValue(), restrictions.indexHints())
                            .orElse(null) instanceof PhraseQuery;
    }

    /**
     * @param facetCounts the bound facets of a request with FACET BY, see {@code executeInternal}
     */
    private ReadQuery getQuery(QueryOptions options,
                               ClientState state,
                               ColumnFilter columnFilter,
                               long nowInSec,
                               int userLimit,
                               int perPartitionLimit,
                               int userOffset,
                               AggregationSpecification aggregationSpec,
                               @Nullable Facets.Counts facetCounts)
    {
        if (restrictions.multiColumnBm25Columns() != null)
        {
            TableMetadata current = Schema.instance.getTableMetadata(table.id);
            TableMetadata effective = current != null ? current : table;
            if (!effective.params.allowMultiColumnBm25())
                throw new InvalidRequestException(String.format(StatementRestrictions.MULTI_COLUMN_BM25_NOT_ALLOWED_MESSAGE,
                                                                effective, effective));
        }

        IndexRegistry indexRegistry = IndexRegistry.obtain(table);
        SelectOptions boundOptions = selectOptions.bind(options);
        // The filters of a query with facets are guarded together with the conditions of the facets. A read of facets does
        // that when it binds them. The read of their rows does it here, as it is the first of the two.
        boolean guardFilters = facets == null && facetCounts == null;
        boolean countsDocuments = aggregationSpec == AggregationSpecification.AGGREGATE_EVERYTHING && selection.ignoresOrder();
        int limit = userOffset == NO_OFFSET ? userLimit : IntMath.saturatedAdd(userLimit, userOffset);
        RowFilter restrictionsFilter = restrictions.getRowFilter(indexRegistry, options, state, boundOptions, guardFilters, limit, countsDocuments);
        if ((facetStatement != null || facets != null) && restrictionsFilter.customExpression != null)
            restrictionsFilter.customExpression.validateForFacets();
        if (facets != null || countsDocuments && isOrderedByValues(restrictionsFilter))
            restrictionsFilter = restrictionsFilter.withoutOrder();
        if (facets == null && facetCounts != null)
        {
            facetCounts.guardFilters(restrictionsFilter, state);
            for (RowFilter.Expression expression : restrictionsFilter.expressions())
                checkFalse(expression.operator() == Operator.BM25 && isPhrase(expression, indexRegistry), FACET_BY_BM25_PHRASE_ERROR);
        }
        RowFilter rowFilter = SystemKeyspacesFiltering.filter(restrictionsFilter, table, state);
        authorizeCustomExpressions(rowFilter, state);
        boolean hasIndexBasedOrdering = restrictions.hasIndexBasedOrdering();
        if (!hasIndexBasedOrdering && rowFilter.hasANN())
        {
            // the value of a custom expression has the order
            hasIndexBasedOrdering = true;
            columnFilter = withOrderOfExpression(columnFilter, rowFilter, indexRegistry, state);
        }
        DataLimits dataLimits = getDataLimits(state, userLimit, perPartitionLimit, userOffset, aggregationSpec);

        if (restrictions.hasIndexBasedOrdering() && rowFilter.scalarOrdering() != null)
        {
            PagingState paging = options.getPagingState();
            PageSize size = options.getPageSize();
            boolean enabled = CassandraRelevantProperties.SAI_ENABLE_DEEP_PAGING.getBoolean()
                              && size.isDefined() && size.rows() > 0 && size.getUnit() == PageSize.PageUnit.ROWS
                              && perPartitionLimit == NO_LIMIT && !parameters.isDistinct
                              && userOffset == NO_OFFSET && aggregationSpec == null && dataLimits.bytes() == NO_LIMIT;
            checkFalse(paging != null && !enabled, "Sorted paging requires row paging and cassandra.sai.enable_deep_paging");
            boolean paged = enabled && (paging != null || userLimit > Math.min(size.getSize(), MAX_TOP_K));
            String refusal = paged ? sortedPagingRefusal(options, state, rowFilter.scalarOrdering()) : null;
            if (refusal != null)
            {
                // Without paging, a query within the top-K limit returns all its rows at once.
                checkTrue(paging == null && userLimit <= MAX_TOP_K, refusal);
                paged = false;
            }
            if (paged)
            {
                checkFalse(paging != null && (paging.partitionKey == null || !paging.partitionKey.hasRemaining()
                                               || paging.rowMark != null || paging.remaining <= 0
                                               || paging.remaining > userLimit || paging.remainingInPartition != 0),
                           "Invalid sorted paging state");
                size.guard(table(), state);
                int remaining = paging == null ? userLimit : paging.remaining;
                int pageLimit = Math.min(MAX_TOP_K, size.minRowsCount(remaining));
                dataLimits = dataLimits.forPaging(PageSize.inRows(pageLimit));
                rowFilter = rowFilter.withOrderingCursor(paging == null ? ByteBufferUtil.EMPTY_BYTE_BUFFER : paging.partitionKey);
            }
        }

        // The replicas return the rows of a top-K query in the order of their keys, so a limit on their size could leave out
        // the best ones. It is applied to the result, see limitPageWeight.
        if (hasIndexBasedOrdering)
            dataLimits = dataLimits.withBytesLimit(NO_LIMIT);

        // A top-K read is downgraded to a consistency level without reconciliation below. If its filter is strict, it
        // reads the same way with the filter of the downgraded level, so it's built with that filter from the start.
        RowFilter queryFilter = rowFilter.hasOrdering()
                                && rowFilter.needsReconciliation()
                                && rowFilter.isStrict()
                                && !options.getConsistency().isSerialConsistency()
                                ? rowFilter.withoutReconciliation()
                                : rowFilter;
        ReadQuery query = getReadQuery(options, state, columnFilter, queryFilter, dataLimits, nowInSec);

        // Whether the read uses an index is decided from its index query plan rather than from the restrictions, which
        // don't say whether an index serves the restrictions nested in disjunctions: it doesn't serve those with a
        // branch it doesn't support, such as "x = 1 OR (a = 1 AND b = 2)" with x unindexed, which is a filtering read.
        if (restrictions.isKeyRange() && hasIndexQueryPlan(query) && !SchemaConstants.isLocalSystemKeyspace(table.keyspace))
            Guardrails.nonPartitionRestrictedIndexQueryEnabled.ensureEnabled(state);

        checkOrderingWithoutIndex(query);
        checkPartitionKeyINIndex(query);
        checkIndexOfOrderedExpression(rowFilter, query);
        checkScoreOfExpression(rowFilter, state);

        checkSerialReads(rowFilter, options.getConsistency());

        // Top-K queries and sorted searches of an index that can't reconcile the answers of several replicas
        if (hasIndexBasedOrdering || readsOneReplica(rowFilter))
        {
            // We aren't going to allow SERIAL at all, so we can error out on those.
            checkFalse(options.getConsistency() == ConsistencyLevel.LOCAL_SERIAL ||
                       options.getConsistency() == ConsistencyLevel.SERIAL,
                       String.format(TOPK_CONSISTENCY_LEVEL_ERROR, options.getConsistency()));

            // Consistency levels with more than one replica are downgraded to ONE/LOCAL_ONE.
            if (options.getConsistency() != ConsistencyLevel.ONE &&
                options.getConsistency() != ConsistencyLevel.LOCAL_ONE &&
                options.getConsistency() != ConsistencyLevel.NODE_LOCAL)
            {
                ConsistencyLevel supplied = options.getConsistency();
                ConsistencyLevel downgrade = supplied.isDatacenterLocal() ? ConsistencyLevel.LOCAL_ONE : ConsistencyLevel.ONE;
                options.updateConsistency(downgrade);
                // a response with facets has no warnings, see execute
                if (facetCounts == null)
                    ClientWarn.instance.warn(String.format(TOPK_CONSISTENCY_LEVEL_WARNING, supplied, downgrade));

                // The row filter was built for the requested consistency level, which needs reconciliation, so it
                // would ask the replicas to relax their filtering (see RowFilter#isStrict). The query reads with the
                // filter of the downgraded consistency level, which doesn't need reconciliation: it was built with it
                // if the filter is strict, and is built again otherwise. The filter is derived from the one we have,
                // so that its validations and guardrails don't run twice.
                if (queryFilter != rowFilter)
                {
                    rowFilter = queryFilter;
                }
                else if (rowFilter.needsReconciliation())
                {
                    rowFilter = rowFilter.withoutReconciliation();
                    queryFilter = rowFilter;
                    query = getReadQuery(options, state, columnFilter, rowFilter, dataLimits, nowInSec);
                }
            }
        }

        // Handle additional validation for topK queries
        if (hasIndexBasedOrdering)
        {
            // We don't support offset for top-k queries.
            checkFalse(userOffset != NO_OFFSET, String.format(TOPK_OFFSET_ERROR, userOffset));

            // We don't support aggregation for top-k queries because we don't support paging.
            checkFalse(aggregationSpec != null, TOPK_AGGREGATION_ERROR);
        }
        else if (queryFilter != rowFilter && !query.isEmpty())
        {
            // an ordering that no index serves isn't top-K, so the read keeps the filter of its consistency level
            query = getReadQuery(options, state, columnFilter, rowFilter, dataLimits, nowInSec);
        }

        // Reject the DataStax-only parts of the filter (operators, OR...) while there are nodes that can't
        // deserialize them, or evaluate them differently, such as Apache Cassandra nodes during an upgrade. Local
        // tables are never sent to them. Other queries that only run locally (e.g. internal ones) are rejected too unless
        // at NODE_LOCAL, as where they run isn't known here.
        if (!table.isVirtual() && !SchemaConstants.isLocalSystemKeyspace(table.keyspace))
            rowFilter.validateForPeers(table.keyspace, options.getConsistency(), isFilteredBySAI(query));

        guardIntersectFiltering(rowFilter, state);

        query.validateSelectOptions(boundOptions, state, options.getConsistency());
        checkGroupByFunctionPeers(query, options.getConsistency());

        // If there's a secondary index that the command can use, have it validate the request parameters.
        query.maybeValidateIndexes();

        return query;
    }

    /**
     * Refuses a query with a GROUP BY function while it can contact a node on a messaging version before 5.0, as
     * DataStax 4.0 nodes can't deserialize one, see {@link DataStaxFeatureSupport#nodesNotSupporting}.
     */
    private void checkGroupByFunctionPeers(ReadQuery query, ConsistencyLevel consistency)
    {
        AggregationSpecification groupBy = query.limits().groupBySpecification();
        if (groupBy == null || groupBy.kind() != AggregationSpecification.Kind.AGGREGATE_BY_PK_PREFIX_WITH_SELECTOR)
            return;

        Set<InetAddressAndPort> unsupported = DataStaxFeatureSupport.nodesNotSupporting(table.keyspace, consistency, MessagingService::isVersion50OrLater);
        if (!unsupported.isEmpty())
            throw invalidRequest(GROUP_BY_FUNCTION_PEER_VERSION_ERROR, unsupported);
    }

    /**
     * Rejects ORDER BY on clustering columns for a read that uses an index, which can't read in reverse clustering
     * order. The ordering is rejected at preparation if the top-level restrictions use an index (see
     * verifyOrderingIsAllowed), and here if a nested one does. Orderings that an index serves, such as ANN, are in the
     * row filter.
     */
    private void checkOrderingWithoutIndex(ReadQuery query)
    {
        checkFalse(!parameters.orderings.isEmpty() && !restrictions.hasIndexBasedOrdering() && hasIndexQueryPlan(query),
                   ORDER_BY_WITH_INDEX_MESSAGE);
    }

    /**
     * Rejects a read of the partitions of an IN on the partition key that uses an index that can't serve it. The index
     * depends on the index hints and on sai_options.prioritize_over_legacy_index when several indexes can serve the read.
     */
    private void checkPartitionKeyINIndex(ReadQuery query)
    {
        if (restrictions.isKeyRange() || !restrictions.keyIsInRelation())
            return;

        checkFalse(usesIndexWithoutPartitionKeyIN(query), StatementRestrictions.INDEX_WITH_IN_ON_PK_MESSAGE);
        if (query instanceof SinglePartitionReadQuery.Group)
        {
            for (SinglePartitionReadQuery partitionQuery : ((SinglePartitionReadQuery.Group<?>) query).queries)
                checkFalse(usesIndexWithoutPartitionKeyIN(partitionQuery), StatementRestrictions.INDEX_WITH_IN_ON_PK_MESSAGE);
        }
    }

    private static boolean usesIndexWithoutPartitionKeyIN(ReadQuery query)
    {
        return query.indexQueryPlan() != null && !query.indexQueryPlan().supportsPartitionKeyIN();
    }

    /**
     * The coordinator merges the rows of the replicas by a column that isn't in the prepared selection, and that the
     * client doesn't get. It doesn't need the columns of the expression, which the replicas test.
     */
    private ColumnFilter withOrderOfExpression(ColumnFilter columnFilter, RowFilter rowFilter, IndexRegistry indexRegistry, ClientState state)
    {
        Index index = indexRegistry.getIndex(rowFilter.customExpression.getTargetIndex());
        for (RowFilter.Expression expression : rowFilter.root().expressions())
        {
            if (expression.operator() != Operator.ANN)
                continue;
            if (index == null)
                throw IndexRestrictions.indexNotFound(rowFilter.customExpression.getTargetIndex().name, table);
            Integer candidates = expression.annOptions().rerankK;
            if (candidates != null)
                Guardrails.annRerankKMaxValue.guard(candidates, "candidates", false, state);

            ColumnFilter.Builder builder = columnFilter.isWildcard() ? ColumnFilter.selectionBuilder() : ColumnFilter.allRegularColumnsBuilder(table, false);
            for (ColumnMetadata column : columnFilter.isWildcard() ? table.regularAndStaticColumns() : columnFilter.queriedColumns())
            {
                if (columnFilter.isWildcard() || selection.getColumns().contains(column) || !index.dependsOn(column))
                    builder.add(column, columnFilter);
            }
            builder.add(Ordering.Ann.sortedColumn(expression.column()));
            return builder.build();
        }
        return columnFilter;
    }

    /**
     * Without its index, which can be dropped at any time, the rows would come in the order of their tokens.
     */
    private void checkIndexOfOrderedExpression(RowFilter rowFilter, ReadQuery query)
    {
        RowFilter.CustomExpression expression = rowFilter.customExpression;
        if (expression != null && !query.isEmpty() && !hasIndexQueryPlan(query) && (expression.isOrdered() || rowFilter.hasANN()))
            throw IndexRestrictions.indexNotFound(expression.getTargetIndex().name, table);
    }

    /**
     * Only the value of a custom expression, which can be a bind variable, tells whether the rows have a score.
     */
    private void checkScoreOfExpression(RowFilter rowFilter, ClientState state)
    {
        if (selection.scoreColumn() == null || !parameters.orderings.isEmpty())
            return;

        RowFilter.CustomExpression expression = rowFilter.customExpression;
        ColumnMetadata column = expression == null ? null : expression.selectScore();
        checkNotNull(column, Selectable.WithScore.NO_SCORE);
        // the index can have the column as it was before it got its mask
        authorizeScore(state, table.getColumn(column.name));
        for (ColumnMetadata other : table.columns())
        {
            if (other.isMasked() && expression.isOrderedBy(other))
                authorizeScore(state, other);
        }
    }

    /**
     * Returns whether the given read, or any of the single-partition reads that it groups, has an index query plan.
     */
    private static boolean hasIndexQueryPlan(ReadQuery query)
    {
        if (query.indexQueryPlan() != null)
            return true;

        if (query instanceof SinglePartitionReadQuery.Group)
        {
            for (SinglePartitionReadQuery partitionQuery : ((SinglePartitionReadQuery.Group<?>) query).queries)
            {
                if (partitionQuery.indexQueryPlan() != null)
                    return true;
            }
        }
        return false;
    }

    private static boolean isOrderedByValues(RowFilter filter)
    {
        return filter.customExpression != null && filter.customExpression.isOrderedByValues();
    }

    private static boolean readsOneReplica(RowFilter filter)
    {
        return filter.customExpression != null && filter.customExpression.readsOneReplica();
    }

    private static void checkSerialReads(RowFilter filter, ConsistencyLevel consistency)
    {
        checkFalse(consistency.isSerialConsistency() && filter.customExpression != null && !filter.customExpression.supportsSerialReads(),
                   SERIAL_INDEX_SEARCH_ERROR, consistency);
    }

    /**
     * Returns whether SAI filters the given read, or any of the single-partition reads that it groups.
     */
    private static boolean isFilteredBySAI(ReadQuery query)
    {
        if (query instanceof ReadCommand)
            return ((ReadCommand) query).isFilteredBySAI();

        if (query instanceof SinglePartitionReadQuery.Group)
        {
            for (SinglePartitionReadQuery partitionQuery : ((SinglePartitionReadQuery.Group<?>) query).queries)
            {
                if (partitionQuery instanceof ReadCommand && ((ReadCommand) partitionQuery).isFilteredBySAI())
                    return true;
            }
        }
        return false;
    }

    /**
     * Applies the page weight limit to the rows of a top-K query, in the order of the query.
     */
    private PartitionIterator limitPageWeight(ReadQuery query, PartitionIterator rows, ClientState state)
    {
        int bytesLimit = query.isTopK() ? getPageWeightLimit(state) : NO_LIMIT;
        return bytesLimit == NO_LIMIT
               ? rows
               : query.limits().withBytesLimit(bytesLimit).filter(rows, query.nowInSec(), query.selectsFullPartition(), table.enforceStrictLiveness());
    }

    private static int getPageWeightLimit(ClientState state)
    {
        if (!Guardrails.pageWeight.enabled(state))
            return NO_LIMIT;

        DataStorageSpec.IntBytesBound threshold = GuardrailsConfigProvider.instance.getOrCreate(state).getPageWeightFailThreshold();
        return threshold == null ? NO_LIMIT : threshold.toBytes();
    }

    private ResultMessage.Rows execute(ReadQuery query,
                                       QueryOptions options,
                                       ClientState state,
                                       Selectors selectors,
                                       long nowInSec,
                                       int userLimit,
                                       int userOffset,
                                       AggregationSpecification aggregationSpec,
                                       Dispatcher.RequestTime requestTime,
                                       boolean unmask)
    {
        ResultMessage.Rows msg;
        try (PartitionIterator data = limitPageWeight(query, query.execute(options.getConsistency(), state, requestTime), state))
        {
            msg = processResults(query, data, options, selectors, nowInSec, userLimit, userOffset, aggregationSpec, unmask, state);
        }
        // The iterator is now closed: any doOnClose callbacks (e.g. StorageProxy.getRangeSlice's populateCostSensors)
        // have fired and sensor values are fully populated before we read them below.
        addSensors(msg, options);
        return msg;
    }

    @Override
    public AuditLogContext getAuditLogContext()
    {
        return new AuditLogContext(AuditLogEntryType.SELECT, keyspace(), table.name);
    }

    // Simple wrapper class to avoid some code duplication
    private static abstract class Pager
    {
        protected QueryPager pager;

        protected Pager(QueryPager pager)
        {
            this.pager = pager;
        }

        public static Pager forInternalQuery(QueryPager pager, ReadExecutionController executionController)
        {
            return new InternalPager(pager, executionController);
        }

        public static Pager forDistributedQuery(QueryPager pager, ConsistencyLevel consistency, ClientState clientState)
        {
            return new NormalPager(pager, consistency, clientState);
        }

        public boolean isExhausted()
        {
            return pager.isExhausted();
        }

        public PagingState state()
        {
            return pager.state();
        }

        public abstract PartitionIterator fetchPage(PageSize pageSize, Dispatcher.RequestTime requestTime);

        public abstract PartitionIterator readAll(PageSize pageSize, Dispatcher.RequestTime requestTime);

        public static class NormalPager extends Pager
        {
            private final ConsistencyLevel consistency;
            private final ClientState clientState;

            private NormalPager(QueryPager pager, ConsistencyLevel consistency, ClientState queryState)
            {
                super(pager);
                this.consistency = consistency;
                this.clientState = queryState;
            }

            @Override
            public PartitionIterator fetchPage(PageSize pageSize, Dispatcher.RequestTime requestTime)
            {
                return pager.fetchPage(pageSize, consistency, clientState, requestTime);
            }

            @Override
            public PartitionIterator readAll(PageSize pageSize, Dispatcher.RequestTime requestTime)
            {
                return pager.readAll(pageSize, consistency, clientState, requestTime);
            }
        }

        public static class InternalPager extends Pager
        {
            private final ReadExecutionController executionController;

            private InternalPager(QueryPager pager, ReadExecutionController executionController)
            {
                super(pager);
                this.executionController = executionController;
            }

            @Override
            public PartitionIterator fetchPage(PageSize pageSize, Dispatcher.RequestTime requestTime)
            {
                return pager.fetchPageInternal(pageSize, executionController);
            }

            @Override
            public PartitionIterator readAll(PageSize pageSize, Dispatcher.RequestTime requestTime)
            {
                return pager.readAllInternal(pageSize, executionController);
            }
        }
    }

    private ResultMessage.Rows execute(QueryState state,
                                       ReadQuery query,
                                       Pager pager,
                                       QueryOptions options,
                                       Selectors selectors,
                                       PageSize pageSize,
                                       long nowInSec,
                                       int userLimit,
                                       int userOffset,
                                       AggregationSpecification aggregationSpec,
                                       Dispatcher.RequestTime requestTime,
                                       boolean unmask,
                                       @Nullable Facets.Counts facetCounts)
    {
        pageSize.guard(table(), state.getClientState());

        // Facets don't warn. The Java driver 3 can't read a response that has both warnings and a custom payload.
        if (aggregationSpecFactory != null && facets == null)
        {
            if (!restrictions.hasPartitionKeyRestrictions())
            {
                warn("Aggregation query used without partition key");
                noSpamLogger.warn(String.format("Aggregation query used without partition key on table %s.%s, aggregation type: %s",
                                                 keyspace(), table(), aggregationSpec.kind()));
            }
            else if (restrictions.keyIsInRelation())
            {
                warn("Aggregation query used on multiple partition keys (IN restriction)");
                noSpamLogger.warn(String.format("Aggregation query used on multiple partition keys (IN restriction) on table %s.%s, aggregation type: %s",
                                                 keyspace(), table(), aggregationSpec.kind()));
            }
        }

        // We can't properly do post-query ordering if we page (see #6722)
        // For GROUP BY or aggregation queries we always page internally even if the user has turned paging off
        checkFalse(pageSize.isDefined() && needsPostQueryOrdering(),
                  "Cannot page queries with both ORDER BY and a IN restriction on the partition key;"
                  + " you must either remove the ORDER BY or the IN and sort client side, or disable paging for this query");

        if (facets != null)
            return executeFacets(state, query, pager, options, pageSize, nowInSec, userLimit, requestTime, facetCounts);

        if (aggregationSpec == AggregationSpecification.AGGREGATE_EVERYTHING && selectors.isCountStar()
            && userOffset == NO_OFFSET && userLimit == NO_LIMIT && perPartitionLimit == null && !parameters.isDistinct
            && options.getPagingState() == null && (!pageSize.isDefined() || pageSize.getUnit() == PageSize.PageUnit.ROWS)
            && !restrictions.hasPartitionKeyRestrictions() && !restrictions.hasClusteringColumnsRestrictions()
            && query instanceof PartitionRangeReadCommand && query.indexQueryPlan() instanceof Index.CountingQueryPlan)
        {
            Index.CountingQueryPlan plan = (Index.CountingQueryPlan) query.indexQueryPlan();
            ReadExecutionController local = pager instanceof Pager.InternalPager ? ((Pager.InternalPager) pager).executionController : null;
            ConsistencyLevel consistency = indexCountConsistency(pager, options, state);
            OptionalLong count = plan.tryCount((PartitionRangeReadCommand) query, local, consistency, requestTime,
                                               part -> countRows(part, options, state.getClientState(), requestTime));
            if (count.isPresent())
            {
                ResultSet result = new ResultSet(getResultMetadata().copy());
                result.addRow(Collections.singletonList(ByteBufferUtil.bytes(count.getAsLong())));
                ResultMessage.Rows msg = new ResultMessage.Rows(result);
                addSensors(msg, options);
                return msg;
            }
        }

        // If the query has an offset we silently ignore user-facing paging and return all the rows specified by the
        // limit/offset constraints in one go, since regular key-based paging is not supported when using limit/offest
        // paging. However, we still use the query fetch size to internally page the rows. We do that to avoid loading
        // in memory all the rows that will be discarded by the offset. Key-based paging is also disabled if the offset
        // is explicitly set to zero.
        ResultMessage.Rows msg;
        try (PartitionIterator partitions = userOffset == NO_OFFSET
                                          ? pager.fetchPage(pageSize, requestTime)
                                          : pager.readAll(pageSize, requestTime))
        {
            msg = processResults(query, partitions, options, selectors, nowInSec, userLimit, userOffset, aggregationSpec, unmask, state.getClientState());
        }
        // The iterator is now closed: any doOnClose callbacks (e.g. StorageProxy.getRangeSlice's populateCostSensors)
        // have fired and sensor values are fully populated before we read them below.
        addSensors(msg, options);

        // Please note that the isExhausted state of the pager only gets updated when we've closed the page, so this
        // shouldn't be moved inside the 'try' above.
        if (!pager.isExhausted() && !pager.pager.isTopK())
            msg.result.metadata.setHasMorePages(pager.state());

        return msg;
    }

    /** The aggregation pager uses the time left from the original request for each range the index could not count. */
    private long countRows(PartitionRangeReadCommand command, QueryOptions options, ClientState clientState, Dispatcher.RequestTime requestTime)
    {
        QueryPager pager = getPager(command, options);
        long count = 0;
        try (PartitionIterator partitions = pager.fetchPage(options.getPageSize(), options.getConsistency(), clientState, requestTime))
        {
            while (partitions.hasNext())
            {
                try (RowIterator rows = partitions.next())
                {
                    while (rows.hasNext())
                    {
                        rows.next();
                        count++;
                    }
                }
            }
        }
        return count;
    }

    private ResultMessage.Rows executeFacets(QueryState state,
                                             ReadQuery query,
                                             Pager pager,
                                             QueryOptions options,
                                             PageSize pageSize,
                                             long nowInSec,
                                             int userLimit,
                                             Dispatcher.RequestTime requestTime,
                                             @Nullable Facets.Counts guardedCounts)
    {
        Facets.Counts counts = guardedCounts;
        if (counts == null)
        {
            counts = facets.newCounts(options, state.getClientState());
            counts.guardFilters(query.rowFilter(), state.getClientState());
        }
        if (!countFacetsFromIndexes(counts, state, query, pager, options, pageSize, requestTime))
        {
            try (PartitionIterator partitions = pager.fetchPage(pageSize, requestTime))
            {
                counts.add(partitions, restrictions.returnStaticContentOnPartitionWithNoRows(), nowInSec);
            }
        }
        // The iterator is now closed, so the sensors have the values of the read.
        ResultMessage.Rows msg = new ResultMessage.Rows(counts.toResultSet(userLimit));
        addSensors(msg, options);
        return msg;
    }

    private boolean countFacetsFromIndexes(Facets.Counts counts,
                                           QueryState state,
                                           ReadQuery query,
                                           Pager pager,
                                           QueryOptions options,
                                           PageSize pageSize,
                                           Dispatcher.RequestTime requestTime)
    {
        List<FacetValueCounter> counters = counts.valueCounters();
        return counters != null
               && options.getPagingState() == null && (!pageSize.isDefined() || pageSize.getUnit() == PageSize.PageUnit.ROWS)
               && !restrictions.hasPartitionKeyRestrictions() && !restrictions.hasClusteringColumnsRestrictions()
               && query instanceof PartitionRangeReadCommand
               && FacetIndexCount.tryCount((PartitionRangeReadCommand) query, restrictions.indexHints(), counters,
                                           indexCountConsistency(pager, options, state), requestTime);
    }

    /**
     * Returns the consistency level of a count from indexes, or {@code null} for an internal execution, which has no
     * timeout and gets the errors as they are. A request of a client at NODE_LOCAL is also executed internally, but it
     * has the timeout and errors of other requests.
     */
    @Nullable
    private static ConsistencyLevel indexCountConsistency(Pager pager, QueryOptions options, QueryState state)
    {
        boolean isClientRequest = !(pager instanceof Pager.InternalPager)
                                  || (options.getConsistency() == ConsistencyLevel.NODE_LOCAL && !state.getClientState().isInternal);
        return isClientRequest ? options.getConsistency() : null;
    }

    private void warn(String msg)
    {
        logger.warn(msg);
        // once per request, even if the query is read again after a refusal
        ClientWarn.instance.warn(msg, msg);
    }

    private ResultMessage.Rows processResults(ReadQuery query,
                                              PartitionIterator partitions,
                                              QueryOptions options,
                                              Selectors selectors,
                                              long nowInSec,
                                              int userLimit,
                                              int userOffset,
                                              AggregationSpecification aggregationSpec,
                                              boolean unmask,
                                              ClientState state) throws RequestValidationException
    {
        SortedPagingState.LastRow last = null;
        if (query.isTopK() && query.rowFilter().orderingCursor != null)
        {
            last = new SortedPagingState.LastRow();
            partitions = Transformation.apply(partitions, last);
        }
        ResultSet rset = process(partitions, options, selectors, nowInSec, userLimit, userOffset, aggregationSpec, unmask, state);
        if (last != null && rset.size() == query.limits().count())
        {
            int remaining = options.getPagingState() == null ? userLimit : options.getPagingState().remaining;
            if (remaining != NO_LIMIT)
                remaining -= rset.size();
            if (remaining > 0)
                rset.metadata.setHasMorePages(last.state(query.rowFilter().scalarOrdering(), remaining));
        }
        return new ResultMessage.Rows(rset);
    }

    /// Adds the sensors of the request to its response.
    private void addSensors(ResultMessage<?> msg, QueryOptions options)
    {
        RequestSensors sensors = RequestTracker.instance.get();
        if (sensors != null)
        {
            sensors.syncAllSensors();

            Context context = Context.from(this.table);
            SensorsCustomParams.addSensorToCQLResponse(msg, options.getProtocolVersion(), sensors, context, Type.READ_BYTES);
            SensorsCustomParams.addSensorToCQLResponse(msg, options.getProtocolVersion(), sensors, context, Type.READ_EXECUTION_TIME);
            Context requestContext = Context.from(sensors);
            SensorsCustomParams.addSensorToCQLResponse(msg, options.getProtocolVersion(), sensors, requestContext, Type.READ_COST);
            // Registered only for SERIAL/LOCAL_SERIAL reads (to cover the Paxos write work); absent for regular reads
            // and silently skipped by addSensorToCQLResponse in that case.
            SensorsCustomParams.addSensorToCQLResponse(msg, options.getProtocolVersion(), sensors, requestContext, Type.WRITE_COST);
            SensorsCustomParams.addSensorToCQLResponse(msg, options.getProtocolVersion(), sensors, requestContext, Type.TOTAL_COST);
            // Non-zero only for SERIAL/LOCAL_SERIAL reads (Paxos Prepare+Propose+optional replay Commit); zero
            // for regular reads and silently skipped by addSensorToCQLResponse's zero-value guard in that case.
            SensorsCustomParams.addSensorToCQLResponse(msg, options.getProtocolVersion(), sensors, context, Type.WRITE_EXECUTION_TIME);
            SensorsCustomParams.addSensorToCQLResponse(msg, options.getProtocolVersion(), sensors, context, Type.WRITE_BYTES);
        }
    }

    @Override
    public ResultMessage.Rows executeLocally(QueryState state, QueryOptions options) throws RequestExecutionException, RequestValidationException
    {
        return executeInternal(state, options, options.getNowInSeconds(state), Dispatcher.RequestTime.forImmediateExecution());
    }

    public ResultMessage.Rows executeInternal(QueryState state,
                                              QueryOptions options,
                                              long nowInSec,
                                              Dispatcher.RequestTime requestTime)
    {
        if (!hasFacetsToCount(state, options))
            return executeInternal(state, options, nowInSec, requestTime, null);

        QueryOptions facetOptions = facetOptions(state, options);
        Facets.Counts facetCounts = facetStatement.facets.newCounts(facetOptions, state.getClientState());
        ResultMessage.Rows rows = executeInternal(state, options, nowInSec, requestTime, facetCounts);
        // counts from indexes at NODE_LOCAL have sensors, but reads of rows don't
        RequestTracker.instance.set(null);
        addFacets(rows, facetStatement.executeInternal(state, facetOptions, nowInSec, requestTime, facetCounts));
        return rows;
    }

    private ResultMessage.Rows executeInternal(QueryState state,
                                               QueryOptions options,
                                               long nowInSec,
                                               Dispatcher.RequestTime requestTime,
                                               @Nullable Facets.Counts facetCounts)
    {
        int userLimit = getLimit(options);
        int userPerPartitionLimit = getPerPartitionLimit(options);
        int userOffset = getOffset(options);
        PageSize pageSize = options.getPageSize();
        boolean unmask = state.getClientState().hasTablePermission(table, Permission.UNMASK);

        Selectors selectors = selection.newSelectors(options);
        AggregationSpecification aggregationSpec = getAggregationSpec(options);
        ReadQuery query = getQuery(options,
                                   state.getClientState(),
                                   selectors.getColumnFilter(),
                                   nowInSec,
                                   userLimit,
                                   userPerPartitionLimit,
                                   userOffset,
                                   aggregationSpec,
                                   facetCounts);

        // Sensors are not tracked for internal execution: RequestSensors is only initialised by StorageProxy and the
        // verb handlers (for internode messages), so RequestTracker.instance.get() always returns null here.
        try (ReadExecutionController executionController = query.executionController())
        {
            if (canSkipPaging(query, pageSize, userOffset, aggregationSpec, options, state.getClientState()))
            {
                try (PartitionIterator data = limitPageWeight(query, query.executeInternal(executionController), state.getClientState()))
                {
                    return processResults(query, data, options, selectors, nowInSec, userLimit, userOffset, null, unmask, state.getClientState());
                }
            }

            QueryPager pager = getPager(query, options);

            return execute(state,
                           query,
                           Pager.forInternalQuery(pager, executionController),
                           options,
                           selectors,
                           pageSize,
                           nowInSec,
                           userLimit,
                           userOffset,
                           aggregationSpec,
                           requestTime,
                           unmask,
                           facetCounts);
        }
    }

    @VisibleForTesting
    public QueryPager getPager(ReadQuery query, QueryOptions options)
    {
        QueryPager pager = query.getPager(options.getPagingState(), options.getProtocolVersion());

        if (aggregationSpecFactory == null || query.isEmpty())
            return pager;

        return new AggregationQueryPager(pager, DatabaseDescriptor.getAggregationSubPageSize(), query.limits(), DatabaseDescriptor.getAggregationRpcTimeout(TimeUnit.NANOSECONDS));
    }

    public Map<DecoratedKey, List<Row>> executeRawInternal(QueryOptions options, ClientState state, long nowInSec) throws RequestExecutionException, RequestValidationException
    {
        int userLimit = getLimit(options);
        int userPerPartitionLimit = getPerPartitionLimit(options);
        int userOffset = getOffset(options);
        if (options.getPageSize().isDefined())
            throw new IllegalStateException();
        if (aggregationSpecFactory != null)
            throw new IllegalStateException();

        Selectors selectors = selection.newSelectors(options);
        ReadQuery query = getQuery(options, state, selectors.getColumnFilter(), nowInSec, userLimit, userPerPartitionLimit, userOffset, null);

        Map<DecoratedKey, List<Row>> result = Collections.emptyMap();
        try (ReadExecutionController executionController = query.executionController())
        {
            try (PartitionIterator data = limitPageWeight(query, query.executeInternal(executionController), state))
            {
                while (data.hasNext())
                {
                    try (RowIterator in = data.next())
                    {
                        List<Row> out = Collections.emptyList();
                        while (in.hasNext())
                        {
                            switch (out.size())
                            {
                                case 0:  out = Collections.singletonList(in.next()); break;
                                case 1:  out = new ArrayList<>(out);
                                default: out.add(in.next());
                            }
                        }
                        switch (result.size())
                        {
                            case 0:  result = Collections.singletonMap(in.partitionKey(), out); break;
                            case 1:  result = new TreeMap<>(result);
                            default: result.put(in.partitionKey(), out);
                        }
                    }
                }
                return result;
            }
        }
    }

    public ResultSet process(PartitionIterator partitions, long nowInSec, boolean unmask, ClientState state) throws InvalidRequestException
    {
        QueryOptions options = QueryOptions.DEFAULT;
        Selectors selectors = selection.newSelectors(options);
        return process(partitions, options, selectors, nowInSec, getLimit(options), getOffset(options), getAggregationSpec(options), unmask, state);
    }

    @Override
    public String keyspace()
    {
        return table.keyspace;
    }

    public String table()
    {
        return table.name;
    }

    /**
     * May be used by custom QueryHandler implementations
     */
    public Selection getSelection()
    {
        return selection;
    }

    /**
     * May be used by custom QueryHandler implementations
     */
    public StatementRestrictions getRestrictions()
    {
        return restrictions;
    }

    private ReadQuery getReadQuery(QueryOptions options, ClientState state, ColumnFilter columnFilter,
                                   RowFilter rowFilter, DataLimits limit, long nowInSec)
    {
        if (rowFilter.isUnsatisfiable())
            return ReadQuery.empty(table, limit);

        if (restrictions.isKeyRange())
            return getRangeCommand(options, state, columnFilter, rowFilter, limit, nowInSec);

        // A partition-restricted index query whose replicas relax a non-strict row filter (see RowFilter#isStrict and
        // RowFilter#withReplicaFilteringStrictness) reads its partition with a range read, which reconciles and filters
        // the rows of all the replicas at the coordinator: a single-partition read would return the unfiltered rows of
        // one replica when the digests match. Whether the replicas use an index is decided from the commands, whose
        // index plan covers nested expressions. Reads of several partitions stay single-partition reads, which don't
        // compare digests when their replicas may return candidate rows (see ReadCommand#returnsCandidateRows).
        if (rowFilter.isStrict())
            return getSliceCommands(options, state, columnFilter, rowFilter, limit, nowInSec);

        ReadQuery sliceQuery = getSliceCommands(options, state, columnFilter, rowFilter, limit, nowInSec);
        if (isSinglePartitionRead(sliceQuery) && (restrictions.usesSecondaryIndexing() || hasIndexQueryPlan(sliceQuery)))
        {
            // The range has a single partition, so its per-partition limit is a row limit. It reads the partition and
            // the clusterings of the slice read, so that the key and clustering restrictions aren't evaluated, and
            // their guardrails checked, a second time.
            SinglePartitionReadQuery partitionQuery = ((SinglePartitionReadQuery.Group<?>) sliceQuery).queries.get(0);
            DecoratedKey key = partitionQuery.partitionKey();
            DataRange dataRange = new DataRange(new Bounds<>(key, key), partitionQuery.clusteringIndexFilter());
            return PartitionRangeReadQuery.create(table, nowInSec, columnFilter, rowFilter, perPartitionLimitAsRowLimit(limit), dataRange);
        }

        return sliceQuery;
    }

    private static boolean isSinglePartitionRead(ReadQuery query)
    {
        return query instanceof SinglePartitionReadQuery.Group
               && ((SinglePartitionReadQuery.Group<?>) query).queries.size() == 1;
    }

    private ReadQuery getSliceCommands(QueryOptions options, ClientState state, ColumnFilter columnFilter,
                                       RowFilter rowFilter, DataLimits limit, long nowInSec)
    {
        Collection<ByteBuffer> keys = restrictions.getPartitionKeys(options, state);
        if (keys.isEmpty())
            return ReadQuery.empty(table, limit);

        if (restrictions.keyIsInRelation())
        {
            Guardrails.partitionKeysInSelect.guard(keys.size(), table.name, false, state);
        }

        ClusteringIndexFilter filter = makeClusteringIndexFilter(options, state, columnFilter);
        if (filter == null || filter.isEmpty(table.comparator))
            return ReadQuery.empty(table, limit);

        List<DecoratedKey> decoratedKeys = new ArrayList<>(keys.size());
        for (ByteBuffer key : keys)
        {
            QueryProcessor.validateKey(key);
            decoratedKeys.add(table.partitioner.decorateKey(ByteBufferUtil.clone(key)));
        }

        SinglePartitionReadQuery.Group<? extends SinglePartitionReadQuery> group =
            SinglePartitionReadQuery.createGroup(table, nowInSec, columnFilter, rowFilter, limit, decoratedKeys, filter);

        return group;
    }

    /**
     * Returns the slices fetched by this SELECT, assuming an internal call (no bound values in particular).
     * <p>
     * Note that if the SELECT intrinsically selects rows by names, we convert them into equivalent slices for
     * the purpose of this method. This is used for MVs to restrict what needs to be read when we want to read
     * everything that could be affected by a given view (and so, if the view SELECT statement has restrictions
     * on the clustering columns, we can restrict what we read).
     */
    public Slices clusteringIndexFilterAsSlices()
    {
        QueryOptions options = QueryOptions.forInternalCalls(Collections.emptyList());
        ClientState state = ClientState.forInternalCalls();
        ColumnFilter columnFilter = selection.newSelectors(options).getColumnFilter();
        ClusteringIndexFilter filter = makeClusteringIndexFilter(options, state, columnFilter);
        if (filter instanceof ClusteringIndexSliceFilter)
            return ((ClusteringIndexSliceFilter)filter).requestedSlices();

        Slices.Builder builder = new Slices.Builder(table.comparator);
        for (Clustering<?> clustering: ((ClusteringIndexNamesFilter)filter).requestedRows())
            builder.add(Slice.make(clustering));
        return builder.build();
    }

    /**
     * Returns a read command that can be used internally to query all the rows queried by this SELECT for a
     * give key (used for materialized views). It reads without indexes.
     */
    public SinglePartitionReadCommand internalReadForView(DecoratedKey key, long nowInSec)
    {
        QueryOptions options = QueryOptions.forInternalCalls(Collections.emptyList());
        ClientState state = ClientState.forInternalCalls();
        ColumnFilter columnFilter = selection.newSelectors(options).getColumnFilter();
        ClusteringIndexFilter filter = makeClusteringIndexFilter(options, state, columnFilter);
        RowFilter rowFilter = getRowFilter(options, state, IndexRegistry.EMPTY);
        return SinglePartitionReadCommand.create(table, nowInSec, columnFilter, rowFilter, DataLimits.NONE, key, filter, null);
    }

    /**
     * Returns the query that materialized views use to select keys and clusterings. Like
     * {@link #rowFilterForInternalCalls}, its filter uses no index analyzer.
     */
    public ReadQuery queryForView(long nowInSec)
    {
        QueryOptions options = QueryOptions.forInternalCalls(Collections.emptyList());
        ClientState state = ClientState.forInternalCalls();
        ColumnFilter columnFilter = selection.newSelectors(options).getColumnFilter();
        RowFilter rowFilter = getRowFilter(options, state, IndexRegistry.EMPTY);
        return getReadQuery(options, state, columnFilter, rowFilter, DataLimits.NONE, nowInSec);
    }

    /**
     * The {@code RowFilter} for this SELECT, assuming an internal call (no bound values in particular).
     */
    public RowFilter rowFilterForInternalCalls()
    {
        return getRowFilter(QueryOptions.forInternalCalls(Collections.emptyList()),
                            ClientState.forInternalCalls(),
                            IndexRegistry.EMPTY);
    }

    /**
     * Returns the limits of a read of a single partition with its per-partition limit folded into its row limit
     * ({@code PER PARTITION LIMIT p LIMIT l} selects the same rows as {@code LIMIT min(p, l)}), so that replica
     * filtering protection reads the partition in pages and short read protection can grow its requests. GROUP BY and
     * DISTINCT limits are left as they are.
     */
    private static DataLimits perPartitionLimitAsRowLimit(DataLimits limits)
    {
        if (limits.perPartitionCount() == NO_LIMIT || limits.isDistinct() || limits.isGroupByLimit())
            return limits;

        DataLimits rowLimit = DataLimits.cqlLimits(Math.min(limits.count(), limits.perPartitionCount()));
        return limits.bytes() == NO_LIMIT ? rowLimit : rowLimit.withBytesLimit(limits.bytes());
    }

    private ReadQuery getRangeCommand(QueryOptions options, ClientState state, ColumnFilter columnFilter,
                                      RowFilter rowFilter, DataLimits limit, long nowInSec)
    {
        ClusteringIndexFilter clusteringIndexFilter = makeClusteringIndexFilter(options, state, columnFilter);
        if (clusteringIndexFilter == null)
            return ReadQuery.empty(table, limit);

        // The LIMIT provided by the user is the number of CQL row he wants returned.
        // We want to have getRangeSlice to count the number of columns, not the number of keys.
        AbstractBounds<PartitionPosition> keyBounds = restrictions.getPartitionKeyBounds(options);
        if (keyBounds == null)
            return ReadQuery.empty(table, limit);

        return PartitionRangeReadQuery.create(table, nowInSec, columnFilter, rowFilter, limit, new DataRange(keyBounds, clusteringIndexFilter));
    }

    private ClusteringIndexFilter makeClusteringIndexFilter(QueryOptions options, ClientState state, ColumnFilter columnFilter)
    {
        if (parameters.isDistinct)
        {
            // We need to be able to distinguish between partition having live rows and those that don't. But
            // doing so is not trivial since "having a live row" depends potentially on
            //   1) when the query is performed, due to TTLs
            //   2) how thing reconcile together between different nodes
            // so that it's hard to really optimize properly internally. So to keep it simple, we simply query
            // for the first row of the partition and hence uses Slices.ALL. We'll limit it to the first live
            // row however in getLimit().
            return new ClusteringIndexSliceFilter(Slices.ALL, false);
        }

        if (restrictions.isDisjunction())
        {
            return new ClusteringIndexSliceFilter(Slices.ALL, false);
        }

        if (restrictions.isColumnRange())
        {
            Slices slices = makeSlices(options);
            if (slices == Slices.NONE && !selection.containsStaticColumns())
                return null;

            return new ClusteringIndexSliceFilter(slices, isReversed);
        }

        NavigableSet<Clustering<?>> clusterings = getRequestedRows(options, state);
        // We can have no clusterings if either we're only selecting the static columns, or if we have
        // a 'IN ()' for clusterings. In that case, we still want to query if some static columns are
        // queried. But we're fine otherwise.
        if (clusterings.isEmpty() && columnFilter.fetchedColumns().statics.isEmpty())
            return null;

        return new ClusteringIndexNamesFilter(clusterings, isReversed);
    }

    @VisibleForTesting
    public Slices makeSlices(QueryOptions options)
    throws InvalidRequestException
    {
        SortedSet<ClusteringBound<?>> startBounds = restrictions.getClusteringColumnsBounds(Bound.START, options);
        SortedSet<ClusteringBound<?>> endBounds = restrictions.getClusteringColumnsBounds(Bound.END, options);
        assert startBounds.size() == endBounds.size();

        // The case where startBounds == 1 is common enough that it's worth optimizing
        if (startBounds.size() == 1)
        {
            ClusteringBound<?> start = startBounds.first();
            ClusteringBound<?> end = endBounds.first();
            return Slice.isEmpty(table.comparator, start, end)
                 ? Slices.NONE
                 : Slices.with(table.comparator, Slice.make(start, end));
        }

        Slices.Builder builder = new Slices.Builder(table.comparator, startBounds.size());
        Iterator<ClusteringBound<?>> startIter = startBounds.iterator();
        Iterator<ClusteringBound<?>> endIter = endBounds.iterator();
        while (startIter.hasNext() && endIter.hasNext())
        {
            ClusteringBound<?> start = startIter.next();
            ClusteringBound<?> end = endIter.next();

            // Ignore slices that are nonsensical
            if (Slice.isEmpty(table.comparator, start, end))
                continue;

            builder.add(start, end);
        }

        return builder.build();
    }

    /**
     * Returns why a query with the given ordering can't be paged, or {@code null} if it can.
     */
    @Nullable
    private String sortedPagingRefusal(QueryOptions options, ClientState state, RowFilter.Expression ordering)
    {
        // The paging state only holds the value of one column.
        if (!ordering.tieBreakers().isEmpty())
            return "Sorted paging doesn't support ORDER BY on several columns";

        // The rows without a value have no term to resume from.
        if (Ordering.NullPlacement.decode(ordering.getIndexValue()) != Ordering.NullPlacement.DEFAULT)
            return "Sorted paging doesn't support NULLS FIRST and NULLS LAST";

        if (!options.getProtocolVersion().isGreaterThan(ProtocolVersion.V3))
            return "Sorted paging requires native protocol v4 or later";

        if (!MessagingService.supportsDataStax23Features(MessagingService.featureVersion())
            || !DataStaxFeatureSupport.nodesNotSupportingInAnyMode(table.keyspace, options.getConsistency(),
                                                                   MessagingService::supportsDataStax23Features).isEmpty())
            return "Sorted paging requires all participating nodes to support DS 23 in the 5.0 family";

        return maskedPagingRefusal(state, ordering.column()::equals);
    }

    /**
     * The paging state of a sorted query holds the values that it is sorted by and the primary key.
     *
     * @param sortedBy whether the order of the rows depends on a column
     * @return why the user can't have a paging state, or {@code null} if they can
     */
    @Nullable
    private String maskedPagingRefusal(ClientState state, Predicate<ColumnMetadata> sortedBy)
    {
        if (!table.hasMaskedColumns() || state.hasTablePermission(table, Permission.UNMASK))
            return null;

        for (ColumnMetadata column : table.columns())
            if (column.isMasked() && sortedBy.test(column))
                return "Sorted paging on a masked column requires UNMASK";
        for (ColumnMetadata key : table.primaryKeyColumns())
            if (key.isMasked())
                return "Sorted paging with a masked primary key requires UNMASK";
        return null;
    }

    /**
     * Whether a query that a custom expression sorts returns all its rows at once, as the user can't have its paging state.
     */
    private boolean needsSinglePage(ReadQuery query, int userOffset, @Nullable AggregationSpecification aggregationSpec, QueryOptions options, ClientState state)
    {
        RowFilter.CustomExpression expression = query.rowFilter().customExpression;
        if (expression == null || !expression.isOrdered())
            return false;

        String refusal = maskedPagingRefusal(state, expression::isOrderedBy);
        if (refusal == null)
            return false;
        checkTrue(options.getPagingState() == null, refusal);
        // these are in one page anyway
        if (userOffset != NO_OFFSET || aggregationSpec != null)
            return false;
        checkTrue(query.limits().count() <= MAX_TOP_K, refusal);
        return true;
    }

    private DataLimits getDataLimits(ClientState clientState,
                                     int userLimit,
                                     int perPartitionLimit,
                                     int userOffset,
                                     AggregationSpecification aggregationSpec)
    {
        assert userOffset == NO_OFFSET || userLimit != NO_LIMIT : "Cannot use OFFSET without LIMIT";

        if (userOffset != NO_OFFSET)
            Guardrails.offsetRows.guard(userOffset, "Select query", false, clientState);

        int fetchLimit = userLimit == NO_LIMIT || userOffset == NO_OFFSET ? userLimit : IntMath.saturatedAdd(userLimit, userOffset);
        int cqlRowLimit = NO_LIMIT;
        int cqlPerPartitionLimit = NO_LIMIT;

        // If we do post ordering we need to get all the results sorted before we can trim them.
        if (aggregationSpec != AggregationSpecification.AGGREGATE_EVERYTHING)
        {
            if (!needsToSkipUserLimit())
                cqlRowLimit = fetchLimit;
            cqlPerPartitionLimit = perPartitionLimit;
        }

        DataLimits limits = null;

        // Aggregation queries work fine on top of the group by paging but to maintain
        // backward compatibility we need to use the old way.
        if (aggregationSpec != null && aggregationSpec != AggregationSpecification.AGGREGATE_EVERYTHING)
        {
            if (parameters.isDistinct)
                limits = DataLimits.distinctLimits(cqlRowLimit);
            else
                limits = DataLimits.groupByLimits(cqlRowLimit,
                                                  cqlPerPartitionLimit,
                                                  NO_LIMIT,
                                                  NO_LIMIT,
                                                  aggregationSpec);
        }
        else
        {
            if (parameters.isDistinct)
                limits = cqlRowLimit == NO_LIMIT ? DataLimits.DISTINCT_NONE : DataLimits.distinctLimits(cqlRowLimit);
            else
                limits = DataLimits.cqlLimits(cqlRowLimit, cqlPerPartitionLimit);
        }

        if (!limits.isGroupByLimit())
        {
            // if the user does not specify any limit, it means there is no limit - when the guardrail is defined, we
            // want to limit the number of rows returned to the user
            if (Guardrails.pageWeight.enabled(clientState))
            {
                int bytesLimit = getPageWeightLimit(clientState);
                String limitStr = USAGE_WARNING_PAGE_WEIGHT + FBUtilities.prettyPrintMemory(bytesLimit);
                ClientWarn.instance.warn(limitStr);
                logger.trace(limitStr);
                limits = limits.forPaging(PageSize.inBytes(bytesLimit));
            }
        }

        return limits;
    }

    /**
     * Returns the limit specified by the user.
     * May be used by custom QueryHandler implementations
     *
     * @return the limit specified by the user or <code>DataLimits.NO_LIMIT</code> if no value
     * as been specified.
     */
    public int getLimit(QueryOptions options)
    {
        return getLimit(limit, options);
    }

    /**
     * Returns the per partition limit specified by the user.
     * May be used by custom QueryHandler implementations
     *
     * @return the per partition limit specified by the user or <code>DataLimits.NO_LIMIT</code> if no value
     * as been specified.
     */
    public int getPerPartitionLimit(QueryOptions options)
    {
        return getLimit(perPartitionLimit, options);
    }

    private int getLimit(Term limit, QueryOptions options)
    {
        int userLimit = NO_LIMIT;

        if (limit != null)
        {
            ByteBuffer b = checkNotNull(limit.bindAndGet(options), "Invalid null value of limit");
            // treat UNSET limit value as 'unlimited'
            if (b != UNSET_BYTE_BUFFER)
            {
                try
                {
                    Int32Type.instance.validate(b);
                    userLimit = Int32Type.instance.compose(b);
                    checkTrue(userLimit > 0, "LIMIT must be strictly positive");
                }
                catch (MarshalException e)
                {
                    throw new InvalidRequestException("Invalid limit value");
                }
            }
        }
        return userLimit;
    }

    public int getOffset(QueryOptions options)
    {
        int userOffset = NO_OFFSET;

        if (offset != null)
        {
            ByteBuffer b = checkNotNull(offset.bindAndGet(options), "Invalid null value of offset");
            // treat UNSET limit value as zero
            if (b != UNSET_BYTE_BUFFER)
            {
                try
                {
                    Int32Type.instance.validate(b);
                    userOffset = Int32Type.instance.compose(b);
                    checkTrue(userOffset >= 0, "Offset must be positive");
                }
                catch (MarshalException e)
                {
                    throw new InvalidRequestException("Invalid offset value");
                }
            }
        }
        return userOffset;
    }

    private NavigableSet<Clustering<?>> getRequestedRows(QueryOptions options, ClientState state) throws InvalidRequestException
    {
        // Note: getRequestedColumns don't handle static columns, but due to CASSANDRA-5762
        // we always do a slice for CQL3 tables, so it's ok to ignore them here
        assert !restrictions.isColumnRange();
        return restrictions.getClusteringColumns(options, state);
    }

    /**
     * May be used by custom QueryHandler implementations
     */
    public RowFilter getRowFilter(QueryOptions options, ClientState state) throws InvalidRequestException
    {
        return getRowFilter(options, state, IndexRegistry.obtain(table));
    }

    public RowFilter getRowFilter(QueryOptions options, ClientState state, IndexRegistry indexRegistry) throws InvalidRequestException
    {
        boolean countsDocuments = getAggregationSpec(options) == AggregationSpecification.AGGREGATE_EVERYTHING && selection.ignoresOrder();
        RowFilter filter = restrictions.getRowFilter(indexRegistry, options, state, selectOptions.bind(options), true, getLimit(options), countsDocuments);
        guardIntersectFiltering(filter, state);
        return SystemKeyspacesFiltering.filter(filter, table, state);
    }

    /**
     * Warns about, or rejects, filtering queries that intersect multiple mutable columns and need reconciliation at the
     * coordinator, as they might miss rows that were partially updated on different replicas (CASSANDRA-19489).
     */
    private void guardIntersectFiltering(RowFilter filter, ClientState state)
    {
        if (filter.needsReconciliation() && filter.isMutableIntersection() && restrictions.needFiltering(table))
            Guardrails.intersectFilteringQueryEnabled.ensureEnabled(state);
    }

    private ResultSet process(PartitionIterator partitions,
                              QueryOptions options,
                              Selectors selectors,
                              long nowInSec,
                              int userLimit,
                              int userOffset,
                              AggregationSpecification aggregationSpec,
                              boolean unmask,
                              ClientState state) throws InvalidRequestException
    {
        GroupMaker groupMaker = aggregationSpec == null ? null : aggregationSpec.newGroupMaker();
        SortedRowsBuilder rows = sortedRowsBuilder(userLimit, userOffset == NO_OFFSET ? 0 : userOffset);
        ResultSetBuilder result = new ResultSetBuilder(getResultMetadata(), selectors, unmask, groupMaker, rows);

        while (partitions.hasNext())
        {
            try (RowIterator partition = partitions.next())
            {
                processPartition(partition, options, result, nowInSec);
            }
        }

        // maybeWarn requires the result set to be built
        ResultSet cqlRows = result.build();
        maybeWarn(result.getSize(), options);

        return cqlRows;
    }

    public static ByteBuffer[] getComponents(TableMetadata metadata, DecoratedKey dk)
    {
        return getComponents(metadata, dk.getKey());
    }

    public static ByteBuffer[] getComponents(TableMetadata metadata, ByteBuffer key)
    {
        if (metadata.partitionKeyColumns().size() == 1)
            return new ByteBuffer[]{ key };
        if (metadata.partitionKeyType instanceof CompositeType)
        {
            return ((CompositeType)metadata.partitionKeyType).split(key);
        }
        else
        {
            return new ByteBuffer[]{ key };
        }
    }

    private void checkReadSize(ResultSet result, QueryOptions options)
    {
        long size = 0;
        if (result.rows instanceof EncodedRows)
        {
            EncodedRows rows = (EncodedRows) result.rows;
            size = rows.dataSize();
            // As in processPartition, a read only fails if there are more rows after it exceeded the threshold.
            maybeFail(rows.dataSizeBeforeLastRow(), options);
        }
        maybeWarn(size, options);
    }

    private void maybeWarn(long size, QueryOptions options)
    {
        if (!options.isReadThresholdsEnabled())
            return;
        ColumnFamilyStore store = cfs();
        if (store != null)
        {
            updatedMetrics(store.metric, restrictions, size);
        }
        long threshold = options.getCoordinatorReadSizeWarnThresholdBytes();
        if (threshold != -1 && size > threshold)
        {
            String msg = String.format("Read on table %s has exceeded the size warning threshold of %,d bytes", table, threshold);
            ClientState state = ClientState.forInternalCalls();
            ClientWarn.instance.warn(msg + " with " + loggableTokens(options, state));
            logger.warn("{} with query {}", msg, asRedactedCQL(options, state));
            if (store != null)
                store.metric.coordinatorReadSizeWarnings.mark();
        }
    }

    private void updatedMetrics(TableMetrics metrics, StatementRestrictions restrictions, long rowsSize)
    {
        boolean isRangeQuery = restrictions.isKeyRange() || restrictions.isDisjunction();
        boolean isIndexQuery = restrictions.usesSecondaryIndexing();

        metrics.coordinatorReadSize.update(rowsSize);

        if (isRangeQuery)
        {
            metrics.coordinatorRangeReadSize.update(rowsSize);
            if (isIndexQuery)
                metrics.coordinatorRangeReadSizeWithIndex.update(rowsSize);
            else
                metrics.coordinatorRangeReadSizeWithoutIndex.update(rowsSize);
        }
        else
        {
            metrics.coordinatorSingleReadSize.update(rowsSize);
            if (isIndexQuery)
                metrics.coordinatorSingleReadSizeWithIndex.update(rowsSize);
            else
                metrics.coordinatorSingleReadSizeWithoutIndex.update(rowsSize);
        }
    }

    private void maybeFail(long size, QueryOptions options)
    {
        if (!options.isReadThresholdsEnabled())
            return;
        long threshold = options.getCoordinatorReadSizeAbortThresholdBytes();
        if (threshold != -1 && size > threshold)
        {
            String msg = String.format("Read on table %s has exceeded the size failure threshold of %,d bytes", table, threshold);
            ClientState state = ClientState.forInternalCalls();
            String clientMsg = msg + " with " + loggableTokens(options, state);
            ClientWarn.instance.warn(clientMsg);
            logger.warn("{} with query {}", msg, asRedactedCQL(options, state));
            ColumnFamilyStore store = cfs();
            if (store != null)
            {
                store.metric.coordinatorReadSizeAborts.mark();
                store.metric.coordinatorReadSize.update(size);
            }
            // read errors require blockFor and recieved (its in the protocol message), but this isn't known;
            // to work around this, treat the coordinator as the only response we care about and mark it failed
            ReadSizeAbortException exception = new ReadSizeAbortException(clientMsg, options.getConsistency(), 0, 1, true,
                                                                          ImmutableMap.of(FBUtilities.getBroadcastAddressAndPort(), RequestFailureReason.READ_SIZE));
            ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(options.getKeyspace());
            StorageProxy.recordReadRegularAbort(options.getConsistency(), exception, metrics);
            throw exception;
        }
    }

    private ColumnFamilyStore cfs()
    {
        return Schema.instance.getColumnFamilyStoreInstance(table.id);
    }

    // Used by ModificationStatement for CAS operations
    public void processPartition(RowIterator partition, QueryOptions options, ResultSetBuilder result, long nowInSec)
    throws InvalidRequestException
    {
        maybeFail(result.getSize(), options);
        ProtocolVersion protocolVersion = options.getProtocolVersion();

        ByteBuffer[] keyComponents = getComponents(table, partition.partitionKey());

        Row staticRow = partition.staticRow();
        // If there is no rows, we include the static content if we should and we're done.
        if (!partition.hasNext())
        {
            if (!staticRow.isEmpty() && restrictions.returnStaticContentOnPartitionWithNoRows())
            {
                result.newRow(protocolVersion, partition.partitionKey(), staticRow.clustering(), selection.getColumns());
                maybeFail(result.getSize(), options);
                for (ColumnMetadata def : selection.getColumns())
                {
                    switch (def.kind)
                    {
                        case PARTITION_KEY:
                            result.add(keyComponents[def.position()]);
                            break;
                        case SYNTHETIC:
                            // the score of a static or partition key column
                        case STATIC:
                            result.add(partition.staticRow().getColumnData(def), nowInSec);
                            break;
                        default:
                            result.add(null);
                    }
                }
            }
            return;
        }

        while (partition.hasNext())
        {
            Row row = partition.next();
            result.newRow(protocolVersion, partition.partitionKey(), row.clustering(), selection.getColumns());

            // reads aren't failed as soon the size exceeds the failure threshold, they're failed once the failure
            // threshold has been exceeded and we start adding more data. We're slightly more permissive to avoid
            // cases where a row can never be read. Since we only warn/fail after entire rows are read, this will
            // still allow the entire dataset to be read with LIMIT 1 queries, even if every row is oversized
            maybeFail(result.getSize(), options);

            // Respect selection order
            for (ColumnMetadata def : selection.getColumns())
            {
                switch (def.kind)
                {
                    case PARTITION_KEY:
                        result.add(keyComponents[def.position()]);
                        break;
                    case CLUSTERING:
                        result.add(row.clustering().bufferAt(def.position()));
                        break;
                    case SYNTHETIC:
                        // treat as REGULAR
                    case REGULAR:
                        result.add(row.getColumnData(def), nowInSec);
                        break;
                    case STATIC:
                        result.add(staticRow.getColumnData(def), nowInSec);
                        break;
                    default:
                        throw new AssertionError();
                }
            }
        }
    }

    private boolean needsToSkipUserLimit()
    {
        // if post query ordering is required, and it's not ordered by an index
        return needsPostQueryOrdering() && !needIndexOrdering();
    }

    private boolean needsPostQueryOrdering()
    {
        // We need post-query ordering only for queries with IN on the partition key and an ORDER BY or index restriction reordering
        return restrictions.keyIsInRelation() && !parameters.orderings.isEmpty() || needIndexOrdering();
    }

    private boolean needIndexOrdering()
    {
        return orderingComparator != null && orderingComparator.indexOrdering();
    }

    /**
     * Orders results when multiple keys are selected (using IN)
     */
    public SortedRowsBuilder sortedRowsBuilder(int limit, int offset)
    {
        assert (orderingComparator != null) == needsPostQueryOrdering()
                : String.format("orderingComparator: %s, needsPostQueryOrdering: %s",
                                orderingComparator, needsPostQueryOrdering());

        if (orderingComparator == null || orderingComparator.indexOrdering())
        {
            return SortedRowsBuilder.create(limit, offset);
        }
        else
        {
            return SortedRowsBuilder.create(limit, offset, orderingComparator);
        }
    }

    public static class RawStatement extends QualifiedStatement<SelectStatement>
    {
        public final Parameters parameters;
        /** The selected columns, or {@code null} to return the facets instead of rows. */
        @Nullable
        public final List<RawSelector> selectClause;
        public final WhereClause whereClause;
        public final Term.Raw limit;
        public final Term.Raw perPartitionLimit;
        public final Term.Raw offset;
        public final SelectOptions options;
        public final List<Facet.Raw> facets;
        /** The one of {@link #withSearch}, as long as the text of the statement lacks it. */
        @Nullable
        private CustomIndexExpression addedSearch;

        public RawStatement(QualifiedName cfName,
                            Parameters parameters,
                            List<RawSelector> selectClause,
                            WhereClause whereClause,
                            Term.Raw limit,
                            Term.Raw perPartitionLimit,
                            Term.Raw offset,
                            SelectOptions options)
        {
            this(cfName, parameters, selectClause, whereClause, limit, perPartitionLimit, offset, options, Collections.emptyList());
        }

        public RawStatement(QualifiedName cfName,
                            Parameters parameters,
                            @Nullable List<RawSelector> selectClause,
                            WhereClause whereClause,
                            Term.Raw limit,
                            Term.Raw perPartitionLimit,
                            Term.Raw offset,
                            SelectOptions options,
                            List<Facet.Raw> facets)
        {
            super(cfName);
            this.parameters = parameters;
            this.selectClause = selectClause;
            this.whereClause = whereClause;
            this.limit = limit;
            this.perPartitionLimit = perPartitionLimit;
            this.offset = offset;
            this.options = options;
            this.facets = facets;
        }

        @Override
        public void setRawCQLStatement(String queryString)
        {
            super.setRawCQLStatement(queryString);
            addedSearch = null;
        }

        @Override
        public SelectStatement prepare(ClientState state, UnaryOperator<String> keyspaceMapper)
        {
            setKeyspace(state);
            return prepare(state, false, keyspaceMapper);
        }

        public SelectStatement prepare(ClientState state, boolean forView, UnaryOperator<String> keyspaceMapper) throws InvalidRequestException
        {
            String ks = keyspaceMapper.apply(keyspace());
            TableMetadata table = Schema.instance.validateTable(ks, name());

            String comment = addedSearch == null || rawCQLStatement == null ? null : addedSearch.toRedactedComment(table);
            if (comment != null)
            {
                RawStatement shown = with(whereClause, parameters.orderings);
                shown.rawCQLStatement = rawCQLStatement + ' ' + comment;
                return shown.prepare(state, forView, keyspaceMapper);
            }

            // Besides actual restrictions (where clauses), prepareRestrictions will include the user-provided index hints,
            // which are needed to determine what indexes to use for the query and to validate whether filtering is needed.
            IndexHints indexHints = options.parseIndexHints(table, IndexRegistry.obtain(table));

            checkTrue(selectClause != null || parameters.orderings.isEmpty(), "ORDER BY is not supported with SELECT FACET");
            // a view has no index to answer them, and refuses them with its other conditions
            DocumentSearch.Rest rest = forView ? null : DocumentSearch.extract(table, whereClause, parameters.orderings, IndexRegistry.obtain(table), indexHints);
            if (rest != null)
                return with(rest.where, rest.orderings).prepare(state, false, keyspaceMapper);

            if (selectClause == null)
            {
                checkTrue(parameters.groups.isEmpty(), "GROUP BY is not supported with SELECT FACET");
                checkNull(perPartitionLimit, "PER PARTITION LIMIT is not supported with SELECT FACET");
                checkNull(offset, "OFFSET is not supported with SELECT FACET");
                return prepareFacets(state, table, whereClause, indexHints, options, prepareLimit(bindVariables, limit, ks, limitReceiver()), false);
            }

            List<Ordering> orderings = getOrderings(table);
            List<Selectable> selectables = RawSelector.toSelectables(selectClause, table, getScoreColumn(table, orderings));
            boolean containsOnlyStaticColumns = selectOnlyStaticColumns(table, selectables);

            // Besides actual restrictions (where clauses), prepareRestrictions will include pseudo-restrictions
            // on indexed columns to allow pushing ORDER BY into the index; see StatementRestrictions::addOrderingRestrictions.
            // Therefore, we don't want to convert an ANN Ordering column into a +score column until after that.
            StatementRestrictions restrictions = prepareRestrictions(
                    state, table, bindVariables, orderings, indexHints, containsOnlyStaticColumns, forView);

            // If we order post-query, the sorted column needs to be in the ResultSet for sorting,
            // even if we don't ultimately ship them to the client (CASSANDRA-4911).
            Map<ColumnMetadata, Ordering> orderingColumns = getOrderingColumns(orderings);
            // +score column for ANN/BM25
            var scoreOrdering = getScoreOrdering(orderings);
            assert scoreOrdering == null || orderingColumns.isEmpty() : "can't have both scored ordering and column ordering";
            if (scoreOrdering != null)
                orderingColumns = scoreOrdering;
            Set<ColumnMetadata> resultSetOrderingColumns = getResultSetOrdering(restrictions, orderingColumns);

            Selection selection = prepareSelection(state,
                                                   table,
                                                   selectables,
                                                   bindVariables,
                                                   resultSetOrderingColumns,
                                                   restrictions);

            if (selection.scoreColumn() != null)
            {
                checkFalse(parameters.isDistinct, "score() is not supported with SELECT DISTINCT");
                checkTrue(parameters.groups.isEmpty(), "score() is not supported with GROUP BY");
                checkFalse(selection.isAggregate(), "score() is not supported with aggregate functions");
            }

            if (parameters.isDistinct)
            {
                checkNull(perPartitionLimit, "PER PARTITION LIMIT is not allowed with SELECT DISTINCT queries");
                validateDistinctSelection(table, selection, restrictions);
            }

            AggregationSpecification.Factory aggregationSpecFactory = getAggregationSpecFactory(table,
                                                                                                bindVariables,
                                                                                                selection,
                                                                                                restrictions,
                                                                                                parameters.isDistinct);

            checkFalse(aggregationSpecFactory == AggregationSpecification.AGGREGATE_EVERYTHING_FACTORY
                       && perPartitionLimit != null,
                       "PER PARTITION LIMIT is not allowed with aggregate queries.");

            ColumnComparator<List<ByteBuffer>> orderingComparator = null;
            boolean isReversed = false;

            if (!orderingColumns.isEmpty())
            {
                assert !forView;
                verifyOrderingIsAllowed(table, restrictions, orderingColumns);
                orderingComparator = getOrderingComparator(selection, restrictions, orderingColumns);
                isReversed = isReversed(table, orderingColumns);
                if (isReversed && orderingComparator != null)
                    orderingComparator = orderingComparator.reverse();
            }

            checkNeedsFiltering(table, restrictions, state);

            checkDisjunctionIsSupported(table, restrictions);

            return new SelectStatement(rawCQLStatement,
                                       table,
                                       bindVariables,
                                       parameters,
                                       selection,
                                       restrictions,
                                       isReversed,
                                       aggregationSpecFactory,
                                       orderingComparator,
                                       prepareLimit(bindVariables, limit, ks, limitReceiver()),
                                       prepareLimit(bindVariables, perPartitionLimit, ks, perPartitionLimitReceiver()),
                                       prepareLimit(bindVariables, offset, ks, offsetReceiver()),
                                       options.prepare(table, bindVariables),
                                       null,
                                       facets.isEmpty() ? null : prepareFacetsOfRows(state, table, indexHints));
        }

        /**
         * Adds a search in a JSON index to the conditions, as {@code expr()} does. For callers in the server, which prepare and execute the result like the statement of a
         * client, with its permissions, limit and consistency level. The text of the prepared statement has the search as a comment without its
         * values, for the logs that show this text. A text that is set after this call stays as it is.
         *
         * @param index the name of the index
         * @param expression with a filter and an order, see {@link org.apache.cassandra.index.json.query.SearchWriter}
         */
        public RawStatement withSearch(String index, ByteBuffer expression)
        {
            CustomIndexExpression search = CustomIndexExpression.search(index, expression);
            List<WhereClause.ExpressionElement> elements = List.of(whereClause.root(), new WhereClause.CustomIndexExpressionElement(search));
            RawStatement statement = with(WhereClause.ofAll(elements), parameters.orderings);
            statement.addedSearch = search;
            return statement;
        }

        /**
         * @return this statement with other conditions and orders
         */
        private RawStatement with(WhereClause where, List<Ordering.Raw> orderings)
        {
            Parameters others = new Parameters(orderings, parameters.groups, parameters.isDistinct, parameters.allowFiltering, parameters.isJson);
            RawStatement statement = new RawStatement(qualifiedName, others, selectClause, where, limit, perPartitionLimit, offset, options, facets);
            statement.bindVariables = bindVariables;
            statement.rawCQLStatement = rawCQLStatement;
            return statement;
        }

        /**
         * Prepares the statement that counts the facets of the rows of this one. They don't depend on the order of the
         * rows, except that an ordering by BM25 also selects them. The included indexes stay in the hints even if only the
         * rows use them, because they also decide what = means and which analyzer has the terms of a column.
         */
        private SelectStatement prepareFacetsOfRows(ClientState state, TableMetadata table, IndexHints indexHints)
        {
            checkFalse(parameters.isDistinct, "FACET BY is not supported with SELECT DISTINCT");
            checkTrue(parameters.groups.isEmpty(), "FACET BY is not supported with GROUP BY");

            BM25Options bm25Options = options.parseBM25Options();
            checkFalse(bm25Options.isDisjunctive(), FACET_BY_DISJUNCTIVE_BM25_ERROR);
            checkFalse(bm25Options.hasPatternOptions(), FACET_BY_PATTERN_BM25_ERROR);

            WhereClause where = whereClause;
            for (Ordering.Raw ordering : parameters.orderings)
            {
                checkFalse(ordering.isMultiColumnBm25(), FACET_BY_MULTI_COLUMN_BM25_ERROR);
                Relation relation = ordering.selectingRelation();
                if (relation != null)
                    where = where.and(relation);
            }
            SelectStatement statement = prepareFacets(state, table, where, indexHints, options.forFacets(), null, true);

            List<Function> functions = new ArrayList<>();
            statement.restrictions.addFunctionsTo(functions);
            for (Function function : functions)
                checkTrue(function.isDeterministic(), FACET_BY_NONDETERMINISTIC_FUNCTION_ERROR, function.name());
            return statement;
        }

        /**
         * Prepares a statement that reads the columns of the facets of all the rows that match the WHERE clause and
         * counts them.
         */
        private SelectStatement prepareFacets(ClientState state,
                                              TableMetadata table,
                                              WhereClause where,
                                              IndexHints indexHints,
                                              SelectOptions options,
                                              @Nullable Term limit,
                                              boolean isJson)
        {
            StatementRestrictions restrictions = StatementRestrictions.create(state,
                                                                              StatementType.SELECT,
                                                                              table,
                                                                              where,
                                                                              bindVariables,
                                                                              Collections.emptyList(),
                                                                              indexHints,
                                                                              false,
                                                                              parameters.allowFiltering,
                                                                              false);
            Facets prepared = Facets.prepare(table, bindVariables, indexHints, facets, isJson);
            Selection selection = Selection.fromSelectors(table,
                                                          new ArrayList<>(prepared.columns()),
                                                          bindVariables,
                                                          Collections.emptySet(),
                                                          restrictions.nonPKRestrictedColumns(false),
                                                          false,
                                                          false,
                                                          restrictions.returnStaticContentOnPartitionWithNoRows());
            checkNeedsFiltering(table, restrictions, state);
            checkDisjunctionIsSupported(table, restrictions);

            return new SelectStatement(rawCQLStatement,
                                       table,
                                       bindVariables,
                                       new Parameters(Collections.emptyList(), Collections.emptyList(), false, parameters.allowFiltering, false),
                                       selection,
                                       restrictions,
                                       false,
                                       AggregationSpecification.AGGREGATE_EVERYTHING_FACTORY,
                                       null,
                                       limit,
                                       null,
                                       null,
                                       options.prepare(table, bindVariables),
                                       prepared,
                                       null);
        }

        /**
         * Returns the synthetic column that {@code score()} selects, or {@code null} if the rows have no score.
         */
        @Nullable
        private ColumnMetadata getScoreColumn(TableMetadata table, List<Ordering> orderings)
        {
            // see checkScoreOfExpression
            if (orderings.isEmpty() && !whereClause.root().conjunctiveForm().expressions().isEmpty())
                return ColumnMetadata.syntheticScoreColumn(table, FloatType.instance);
            if (orderings.isEmpty() || !orderings.get(0).expression.hasScore())
                return null;
            return ColumnMetadata.syntheticScoreColumn(orderings.get(0).expression.getColumn(), FloatType.instance);
        }

        private Map<ColumnMetadata, Ordering> getScoreOrdering(List<Ordering> orderings)
        {
            if (orderings.isEmpty())
                return null;

            var expr = orderings.get(0).expression;
            if (!expr.isScored())
                return null;

            // Create synthetic score column
            ColumnMetadata sourceColumn = expr.getColumn();
            var cm = ColumnMetadata.syntheticScoreColumn(sourceColumn, FloatType.instance);
            return Map.of(cm, orderings.get(0));
        }

        private Set<ColumnMetadata> getResultSetOrdering(StatementRestrictions restrictions, Map<ColumnMetadata, Ordering> orderingColumns)
        {
            if (restrictions.keyIsInRelation() || orderingColumns.values().stream().anyMatch(o -> o.expression.hasNonClusteredOrdering()))
                return orderingColumns.keySet();
            return Collections.emptySet();
        }

        private Selection prepareSelection(ClientState state,
                                           TableMetadata table,
                                           List<Selectable> selectables,
                                           VariableSpecifications boundNames,
                                           Set<ColumnMetadata> resultSetOrderingColumns,
                                           StatementRestrictions restrictions)
        {
            boolean hasGroupBy = !parameters.groups.isEmpty();

            if (hasGroupBy)
                Guardrails.groupByEnabled.ensureEnabled(state);

            boolean isJson = parameters.isJson;
            boolean returnStaticContentOnPartitionWithNoRows = restrictions.returnStaticContentOnPartitionWithNoRows();

            if (selectables.isEmpty()) // wildcard query
            {
                return hasGroupBy || table.hasMaskedColumns()
                       ? Selection.wildcardWithGroupByOrMaskedColumns(table, boundNames, resultSetOrderingColumns, isJson, returnStaticContentOnPartitionWithNoRows)
                       : Selection.wildcard(table, resultSetOrderingColumns, isJson, returnStaticContentOnPartitionWithNoRows);
            }

            return Selection.fromSelectors(table,
                                           selectables,
                                           boundNames,
                                           resultSetOrderingColumns,
                                           restrictions.nonPKRestrictedColumns(false),
                                           hasGroupBy,
                                           isJson,
                                           returnStaticContentOnPartitionWithNoRows);
        }

        /**
         * Checks if the specified selectables select only partition key columns or static columns
         *
         * @param table the table metadata
         * @param selectables the selectables to check
         * @return {@code true} if the specified selectables select only partition key columns or static columns,
         * {@code false} otherwise.
         */
        private boolean selectOnlyStaticColumns(TableMetadata table, List<Selectable> selectables)
        {
            if (table.isStaticCompactTable())
                return false;

            if (!table.hasStaticColumns() || selectables.isEmpty())
                return false;

            return Selectable.selectColumns(selectables, (column) -> column.isStatic())
                    && !Selectable.selectColumns(selectables, (column) -> !column.isPartitionKey() && !column.isStatic());
        }

        /**
         * Returns the columns in the same order as given list used to order the data.
         * @return the columns in the same order as given list used to order the data.
         */
        private Map<ColumnMetadata, Ordering> getOrderingColumns(List<Ordering> orderings)
        {
            if (orderings.isEmpty())
                return Collections.emptyMap();

            return orderings.stream()
                            .filter(ordering -> !ordering.expression.isScored())
                            .collect(Collectors.toMap(ordering -> ordering.expression.getColumn(),
                                                      ordering -> ordering,
                                                      (a, b) -> {
                                                          throw invalidRequest("Column %s cannot appear more than once in ORDER BY", a.expression.getColumn());
                                                      },
                                                      LinkedHashMap::new));
        }

        private List<Ordering> getOrderings(TableMetadata table)
        {
            return parameters.orderings.stream()
                    .map(o -> o.bind(table, bindVariables))
                    .collect(Collectors.toList());
        }

        /**
         * Prepares the restrictions.
         *
         * @param metadata the column family meta data
         * @param boundNames the variable specifications
         * @param orderings the orderings
         * @param indexHints the index hints
         * @param selectsOnlyStaticColumns {@code true} if the query select only static columns, {@code false} otherwise.
         * @return the restrictions
         * @throws InvalidRequestException if a problem occurs while building the restrictions
         */
        private StatementRestrictions prepareRestrictions(ClientState state,
                                                          TableMetadata metadata,
                                                          VariableSpecifications boundNames,
                                                          List<Ordering> orderings,
                                                          IndexHints indexHints,
                                                          boolean selectsOnlyStaticColumns,
                                                          boolean forView) throws InvalidRequestException
        {
            // a view selects and filters its rows without indexes, as CreateViewStatement validates it
            return StatementRestrictions.create(state,
                                             StatementType.SELECT,
                                                metadata,
                                                whereClause,
                                                boundNames,
                                                orderings,
                                                indexHints,
                                                selectsOnlyStaticColumns,
                                                !forView,
                                                parameters.allowFiltering,
                                                forView);
        }

        /** Returns a Term for the limit or null if no limit is set */
        private Term prepareLimit(VariableSpecifications boundNames, Term.Raw limit,
                                  String keyspace, ColumnSpecification limitReceiver) throws InvalidRequestException
        {
            if (limit == null)
                return null;

            Term prepLimit = limit.prepare(keyspace, limitReceiver);
            prepLimit.collectMarkerSpecification(boundNames);
            return prepLimit;
        }

        private static void verifyOrderingIsAllowed(TableMetadata table, StatementRestrictions restrictions, Map<ColumnMetadata, Ordering> orderingColumns) throws InvalidRequestException
        {
            if (orderingColumns.values().stream().anyMatch(o -> o.expression.hasNonClusteredOrdering()))
                return;

            // Index restrictions nested in conjunctions and disjunctions are checked when the read is built, from its
            // index query plan (see getQuery)
            checkFalse(restrictions.usesSecondaryIndexingAtThisLevel(), ORDER_BY_WITH_INDEX_MESSAGE);
            checkFalse(restrictions.isKeyRange(), "ORDER BY is only supported when the partition key is restricted by an EQ or an IN.");

            // check that clustering columns are valid
            int i = 0;
            for (var entry : orderingColumns.entrySet())
            {
                ColumnMetadata def = entry.getKey();
                checkTrue(def.isClusteringColumn(),
                          "Order by is currently only supported on indexed columns and the clustered columns of the PRIMARY KEY, got %s", def.name);
                while (i != def.position())
                {
                    checkTrue(restrictions.isColumnRestrictedByEq(table.clusteringColumns().get(i++)),
                              "Ordering by clustered columns must follow the declared order in the PRIMARY KEY");
                }
                i++;
            }
        }

        private static void validateDistinctSelection(TableMetadata metadata,
                                                      Selection selection,
                                                      StatementRestrictions restrictions)
                                                      throws InvalidRequestException
        {
            checkFalse(restrictions.hasClusteringColumnsRestrictions() ||
                       restrictions.hasRestrictionUnderOr(ColumnMetadata.Kind.CLUSTERING) ||
                       !Iterables.all(restrictions.nonPKRestrictedColumns(true, false), ColumnMetadata::isStatic),
                       "SELECT DISTINCT with WHERE clause only supports restriction by partition key and/or static columns.");

            Collection<ColumnMetadata> requestedColumns = selection.getColumns();
            for (ColumnMetadata def : requestedColumns)
                checkFalse(!def.isPartitionKey() && !def.isStatic(),
                           "SELECT DISTINCT queries must only request partition key columns and/or static columns (not %s)",
                           def.name);

            // If it's a key range, we require that all partition key columns are selected so we don't have to bother
            // with post-query grouping.
            if (!restrictions.isKeyRange())
                return;

            for (ColumnMetadata def : metadata.partitionKeyColumns())
                checkTrue(requestedColumns.contains(def),
                          "SELECT DISTINCT queries must request all the partition key columns (missing %s)", def.name);
        }

        /**
         * Creates the {@code AggregationSpecification.Factory} used to make the aggregates.
         *
         * @param metadata the table metadata
         * @param selection the selection
         * @param restrictions the restrictions
         * @param isDistinct <code>true</code> if the query is a DISTINCT one.
         * @return the {@code AggregationSpecification.Factory} used to make the aggregates
         */
        private AggregationSpecification.Factory getAggregationSpecFactory(TableMetadata metadata,
                                                                           VariableSpecifications boundNames,
                                                                           Selection selection,
                                                                           StatementRestrictions restrictions,
                                                                           boolean isDistinct)
        {
            if (parameters.groups.isEmpty())
                return selection.isAggregate() ? AggregationSpecification.AGGREGATE_EVERYTHING_FACTORY
                                               : null;

            int clusteringPrefixSize = 0;

            Iterator<ColumnMetadata> pkColumns = metadata.primaryKeyColumns().iterator();
            List<ColumnMetadata> columns = null;
            Selector.Factory selectorFactory = null;
            for (Selectable.Raw raw : parameters.groups)
            {
                checkNull(selectorFactory, "Functions are only supported on the last element of the GROUP BY clause");

                Selectable selectable = raw.prepare(metadata);
                ColumnMetadata def = null;

                // For GROUP BY we only allow column names or functions at the higher level.
                if (selectable instanceof WithFunction)
                {
                    WithFunction withFunction = (WithFunction) selectable;
                    validateGroupByFunction(withFunction);
                    columns = new ArrayList<ColumnMetadata>();
                    selectorFactory = selectable.newSelectorFactory(metadata, null, columns, boundNames);
                    checkFalse(columns.isEmpty(), "GROUP BY functions must have one clustering column name as parameter");
                    if (columns.size() > 1)
                        throw invalidRequest("GROUP BY functions accept only one clustering column as parameter, got: %s",
                                             columns.stream().map(c -> c.name.toCQLString()).collect(Collectors.joining(",")));

                    def = columns.get(0);
                    checkTrue(def.isClusteringColumn(),
                              "Group by functions are only supported on clustering columns, got %s", def.name);
                }
                else
                {
                    checkTrue(selectable instanceof ColumnMetadata,
                              "Group by is currently only supported on the columns of the PRIMARY KEY, got %s", selectable);
                    def = (ColumnMetadata) selectable;
                    checkTrue(def.isPartitionKey() || def.isClusteringColumn(),
                              "Group by is currently only supported on the columns of the PRIMARY KEY, got %s", def.name);
                }

                while (true)
                {
                    checkTrue(pkColumns.hasNext(),
                              "Group by currently only support groups of columns following their declared order in the PRIMARY KEY");

                    ColumnMetadata pkColumn = pkColumns.next();

                    if (pkColumn.isClusteringColumn())
                        clusteringPrefixSize++;

                    // As we do not support grouping on only part of the partition key, we only need to know
                    // which clustering columns need to be used to build the groups
                    if (pkColumn.equals(def))
                        break;

                    checkTrue(restrictions.isColumnRestrictedByEq(pkColumn),
                              "Group by currently only support groups of columns following their declared order in the PRIMARY KEY");
                }
            }

            checkFalse(pkColumns.hasNext() && pkColumns.next().isPartitionKey(),
                       "Group by is not supported on only a part of the partition key");

            checkFalse(clusteringPrefixSize > 0 && isDistinct,
                       "Grouping on clustering columns is not allowed for SELECT DISTINCT queries");

            return selectorFactory == null ? AggregationSpecification.aggregatePkPrefixFactory(metadata.comparator, clusteringPrefixSize)
                                           : AggregationSpecification.aggregatePkPrefixFactoryWithSelector(metadata.comparator,
                                                                                                           clusteringPrefixSize,
                                                                                                           selectorFactory,
                                                                                                           columns);
        }

        /**
         * Checks that the function used is a valid one for the GROUP BY clause.
         *
         * @param withFunction the {@code Selectable} from which the function must be retrieved.
         * @return the monotonic scalar function that must be used for determining the groups.
         */
        private void validateGroupByFunction(WithFunction withFunction)
        {
            Function f = withFunction.function;
            checkFalse(f.isAggregate(), "Aggregate functions are not supported within the GROUP BY clause, got: %s", f.name());
        }

        private ColumnComparator<List<ByteBuffer>> getOrderingComparator(Selection selection,
                                                                         StatementRestrictions restrictions,
                                                                         Map<ColumnMetadata, Ordering> orderingColumns)
                                                                   throws InvalidRequestException
        {
            for (Map.Entry<ColumnMetadata, Ordering> e : orderingColumns.entrySet())
            {
                if (e.getValue().expression.hasNonClusteredOrdering())
                    return new IndexColumnComparator();
            }

            if (!restrictions.keyIsInRelation())
                return null;

            List<Integer> idToSort = new ArrayList<>(orderingColumns.size());
            List<Comparator<ByteBuffer>> sorters = new ArrayList<>(orderingColumns.size());

            for (ColumnMetadata orderingColumn : orderingColumns.keySet())
            {
                idToSort.add(selection.getOrderingIndex(orderingColumn));
                sorters.add(orderingColumn.type);
            }

            return idToSort.size() == 1 ? new SingleColumnComparator(idToSort.get(0), sorters.get(0))
                    : new CompositeComparator(sorters, idToSort);
        }

        private boolean isReversed(TableMetadata table, Map<ColumnMetadata, Ordering> orderingColumns) throws InvalidRequestException
        {
            // Nonclustered ordering handles descending logic through ScoreOrderedResultRetriever and TKP
            if (orderingColumns.values().stream().anyMatch(o -> o.expression.hasNonClusteredOrdering()))
                return false;

            Boolean[] clusteredMap = new Boolean[table.clusteringColumns().size()];
            for (var entry : orderingColumns.entrySet())
            {
                ColumnMetadata def = entry.getKey();
                Ordering ordering = entry.getValue();
                // We defined ANN OF to be ASC ordering, as in, "order by near-ness".  But since score goes from
                // 0 (worst) to 1 (closest), we need to reverse the ordering for the comparator when we're sorting
                // by synthetic +score column.
                boolean cqlReversed = ordering.direction == Ordering.Direction.DESC;
                if (def.position() == ColumnMetadata.NO_POSITION)
                    return ordering.expression.isScored() || cqlReversed;
                else
                    clusteredMap[def.position()] = (cqlReversed != def.isReversedType());
            }

            // Check that all boolean in clusteredMap, if set, agrees
            Boolean isReversed = null;
            for (Boolean b : clusteredMap)
            {
                // Column on which order is specified can be in any order
                if (b == null)
                    continue;

                if (isReversed == null)
                {
                    isReversed = b;
                    continue;
                }
                checkTrue(isReversed.equals(b), "Unsupported order by relation");
            }
            assert isReversed != null;
            return isReversed;
        }

        /**
         * This verifies that if the expression contains a disjunction - "value = 1 or value = 2" or "value in (1, 2)"
         * the indexes involved in the query support disjunction.
         */
        private void checkDisjunctionIsSupported(TableMetadata table, StatementRestrictions restrictions) throws InvalidRequestException
        {
            if (!parameters.allowFiltering &&
                restrictions.usesSecondaryIndexing() &&
                restrictions.needsDisjunctionSupport(table))
            {
                restrictions.throwsRequiresIndexSupportingDisjunctionError();
            }
        }

        /** If ALLOW FILTERING was not specified, this verifies that it is not needed */
        private void checkNeedsFiltering(TableMetadata table, StatementRestrictions restrictions, ClientState state) throws InvalidRequestException
        {
            if (parameters.allowFiltering && restrictions.hasIndexBasedOrdering())
            {
                // ANN queries do not currently work correctly when filtering is required, so
                // we fail even though ALLOW FILTERING was passed
                if (restrictions.needFiltering(table))
                    throw invalidRequest(StatementRestrictions.NON_CLUSTER_ORDERING_REQUIRES_ALL_RESTRICTED_NON_PARTITION_KEY_COLUMNS_INDEXED_MESSAGE);
            }
            // non-key-range non-indexed queries cannot involve filtering underneath
            if (!parameters.allowFiltering && (restrictions.isKeyRange() || restrictions.usesSecondaryIndexing()))
            {
                // We will potentially filter data if the row filter is not the identity and there isn't any index group
                // supporting all the expressions in the filter.
                if (restrictions.needFiltering(table))
                {
                    restrictions.throwRequiresAllowFilteringError(table, state);
                }
                if (restrictions.hasClusteringColumnsRestrictions()
                    && restrictions.hasIndexBasedOrdering()
                    && restrictions.hasClusterColumnRestrictionWithoutSupportingIndex(table))
                        restrictions.throwRequiresAllowFilteringError(table, state);
            }
        }

        private ColumnSpecification limitReceiver()
        {
            return new ColumnSpecification(keyspace(), name(), new ColumnIdentifier("[limit]", true), Int32Type.instance);
        }

        private ColumnSpecification perPartitionLimitReceiver()
        {
            return new ColumnSpecification(keyspace(), name(), new ColumnIdentifier("[per_partition_limit]", true), Int32Type.instance);
        }

        private ColumnSpecification offsetReceiver()
        {
            return new ColumnSpecification(keyspace(), name(), new ColumnIdentifier("[offset]", true), Int32Type.instance);
        }

        @Override
        public String toString()
        {
            return MoreObjects.toStringHelper(this)
                              .add("name", qualifiedName)
                              .add("selectClause", selectClause)
                              .add("whereClause", whereClause)
                              .add("isDistinct", parameters.isDistinct)
                              .toString();
        }
    }

    public static class Parameters
    {
        // Public because CASSANDRA-9858
        public final List<Ordering.Raw> orderings;
        public final List<Selectable.Raw> groups;
        public final boolean isDistinct;
        public final boolean allowFiltering;
        public final boolean isJson;

        public Parameters(List<Ordering.Raw> orderings,
                          List<Selectable.Raw> groups,
                          boolean isDistinct,
                          boolean allowFiltering,
                          boolean isJson)
        {
            this.orderings = orderings;
            this.groups = groups;
            this.isDistinct = isDistinct;
            this.allowFiltering = allowFiltering;
            this.isJson = isJson;
        }
    }

    private static abstract class ColumnComparator<T> implements Comparator<T>
    {
        protected final int compare(Comparator<ByteBuffer> comparator, ByteBuffer aValue, ByteBuffer bValue)
        {
            if (aValue == null)
                return bValue == null ? 0 : -1;

            return bValue == null ? 1 : comparator.compare(aValue, bValue);
        }

        public ColumnComparator<T> reverse()
        {
            return new ReversedColumnComparator<>(this);
        }

        /**
         * @return true if ordering is performed by index
         */
        public boolean indexOrdering()
        {
            return false;
        }
    }

    private static class ReversedColumnComparator<T> extends ColumnComparator<T>
    {
        private final ColumnComparator<T> wrapped;

        public ReversedColumnComparator(ColumnComparator<T> wrapped)
        {
            this.wrapped = wrapped;
        }

        @Override
        public int compare(T o1, T o2)
        {
            return wrapped.compare(o2, o1);
        }

        @Override
        public boolean indexOrdering()
        {
            return wrapped.indexOrdering();
        }
    }

    /**
     * Used in orderResults(...) method when single 'ORDER BY' condition where given
     */
    private static class SingleColumnComparator extends ColumnComparator<List<ByteBuffer>>
    {
        private final int index;
        private final Comparator<ByteBuffer> comparator;

        public SingleColumnComparator(int columnIndex, Comparator<ByteBuffer> orderer)
        {
            index = columnIndex;
            comparator = orderer;
        }

        public int compare(List<ByteBuffer> a, List<ByteBuffer> b)
        {
            return compare(comparator, a.get(index), b.get(index));
        }
    }

    private static class IndexColumnComparator extends ColumnComparator<List<ByteBuffer>>
    {
        @Override
        public boolean indexOrdering()
        {
            return true;
        }

        @Override
        public int compare(List<ByteBuffer> o1, List<ByteBuffer> o2)
        {
            throw new UnsupportedOperationException();
        }
    }

    /**
     * Used in orderResults(...) method when multiple 'ORDER BY' conditions where given
     */
    private static class CompositeComparator extends ColumnComparator<List<ByteBuffer>>
    {
        private final List<Comparator<ByteBuffer>> orderTypes;
        private final List<Integer> positions;

        private CompositeComparator(List<Comparator<ByteBuffer>> orderTypes, List<Integer> positions)
        {
            this.orderTypes = orderTypes;
            this.positions = positions;
        }

        public int compare(List<ByteBuffer> a, List<ByteBuffer> b)
        {
            for (int i = 0; i < positions.size(); i++)
            {
                Comparator<ByteBuffer> type = orderTypes.get(i);
                int columnPos = positions.get(i);

                int comparison = compare(type, a.get(columnPos), b.get(columnPos));

                if (comparison != 0)
                    return comparison;
            }

            return 0;
        }
    }

    @Override
    public String toString()
    {
        return ToStringBuilder.reflectionToString(this, ToStringStyle.SHORT_PREFIX_STYLE);
    }

    private String loggableTokens(QueryOptions options, ClientState state)
    {
        if (restrictions.isKeyRange() || (restrictions.usesSecondaryIndexing() && !restrictions.keyIsInRelation()))
        {
            AbstractBounds<PartitionPosition> bounds = restrictions.getPartitionKeyBounds(options);
            return "token range: " + (bounds.inclusiveLeft() ? '[' : '(') +
                   bounds.left.getToken().toString() + ", " +
                   bounds.right.getToken().toString() +
                   (bounds.inclusiveRight() ? ']' : ')');
        }
        else
        {
            Collection<ByteBuffer> keys = restrictions.getPartitionKeys(options, state);
            if (keys.size() == 1)
            {
                return "token: " + table.partitioner.getToken(Iterables.getOnlyElement(keys)).toString();
            }
            else
            {
                StringBuilder sb = new StringBuilder("tokens: [");
                boolean isFirst = true;
                for (ByteBuffer key : keys)
                {
                    if (!isFirst) sb.append(", ");
                    sb.append(table.partitioner.getToken(key).toString());
                    isFirst = false;
                }
                return sb.append(']').toString();
            }
        }
    }

    /**
     * @return a CQL representation of this query for the specified options, with the values redacted so it can be
     * safely written to logs
     */
    private String asRedactedCQL(QueryOptions options, ClientState state)
    {
        ColumnFilter columnFilter = selection.newSelectors(options).getColumnFilter();
        StringBuilder sb = new StringBuilder();

        sb.append("SELECT ").append(queriedColumns().toCQLString(Redaction.REDACT));
        sb.append(" FROM ").append(table.keyspace).append('.').append(table.name);
        if (restrictions.isKeyRange() || (restrictions.usesSecondaryIndexing() && !restrictions.keyIsInRelation()))
        {
            // partition range
            ClusteringIndexFilter clusteringIndexFilter = makeClusteringIndexFilter(options, state, columnFilter);
            if (clusteringIndexFilter == null)
                return "EMPTY";

            RowFilter rowFilter = getRowFilter(options, state);

            // The LIMIT provided by the user is the number of CQL row he wants returned.
            // We want to have getRangeSlice to count the number of columns, not the number of keys.
            AbstractBounds<PartitionPosition> keyBounds = restrictions.getPartitionKeyBounds(options);
            if (keyBounds == null)
                return "EMPTY";

            DataRange dataRange = new DataRange(keyBounds, clusteringIndexFilter);

            if (!dataRange.isUnrestricted(table) || !rowFilter.isEmpty())
            {
                sb.append(" WHERE ");
                // We put the row filter first because the data range can end by "ORDER BY"
                if (!rowFilter.isEmpty())
                {
                    sb.append(rowFilter.toCQLString(Redaction.REDACT));
                    if (!dataRange.isUnrestricted(table))
                        sb.append(" AND ");
                }
                if (!dataRange.isUnrestricted(table))
                    sb.append(dataRange.toCQLString(table, rowFilter, Redaction.REDACT));
            }
        }
        else
        {
            // single partition
            Collection<ByteBuffer> keys = restrictions.getPartitionKeys(options, state);
            if (keys.isEmpty())
                return "EMPTY";
            ClusteringIndexFilter filter = makeClusteringIndexFilter(options, state, columnFilter);
            if (filter == null)
                return "EMPTY";

            sb.append(" WHERE ");

            boolean compoundPk = table.partitionKeyColumns().size() > 1;
            if (compoundPk) sb.append('(');
            sb.append(ColumnMetadata.toCQLString(table.partitionKeyColumns()));
            if (compoundPk) sb.append(')');
            if (keys.size() == 1)
            {
                sb.append(" = ");
                if (compoundPk) sb.append('(');
                DataRange.appendKeyString(sb, table.partitionKeyType, Iterables.getOnlyElement(keys), Redaction.REDACT);
                if (compoundPk) sb.append(')');
            }
            else
            {
                sb.append(" IN (");
                boolean first = true;
                for (ByteBuffer key : keys)
                {
                    if (!first)
                        sb.append(", ");

                    if (compoundPk) sb.append('(');
                    DataRange.appendKeyString(sb, table.partitionKeyType, key, Redaction.REDACT);
                    if (compoundPk) sb.append(')');
                    first = false;
                }

                sb.append(')');
            }

            RowFilter rowFilter = getRowFilter(options, state);
            if (!rowFilter.isEmpty())
                sb.append(" AND ").append(rowFilter.toCQLString(Redaction.REDACT));

            String filterString = filter.toCQLString(table, rowFilter, Redaction.REDACT);
            if (!filterString.isEmpty())
                sb.append(" AND ").append(filterString);
        }

        DataLimits limits = getDataLimits(state, getLimit(options), getPerPartitionLimit(options), getOffset(options), getAggregationSpec(options));
        if (limits != DataLimits.NONE)
            sb.append(' ').append(limits);
        return sb.toString();
    }
}
