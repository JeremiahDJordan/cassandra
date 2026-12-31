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
package org.apache.cassandra.db.filter;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Objects;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.Ordering.NullPlacement;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.restrictions.ExternalRestriction;
import org.apache.cassandra.cql3.restrictions.Restrictions;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.SelectOptions;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionPurger;
import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BaseRowIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.exceptions.IncompatibleMessagingVersionException;
import org.apache.cassandra.exceptions.InvalidPatternException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.DataStaxFeatureSupport;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.index.sai.geo.GeoPredicate;
import org.apache.cassandra.index.sai.geo.GeoText;
import org.apache.cassandra.index.sai.utils.GeoUtil;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;
import org.apache.lucene.util.SloppyMath;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkBindValueSet;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkNotNull;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * A filter on which rows a given query should include or exclude.
 * <p>
 * This corresponds to the restrictions on rows that are not handled by the query
 * {@link ClusteringIndexFilter}. Some of the expressions of this filter may
 * be handled by a 2ndary index, and the rest is simply filtered out from the
 * result set (the later can only happen if the query was using ALLOW FILTERING).
 */
public class RowFilter
{
    private static final Logger logger = LoggerFactory.getLogger(RowFilter.class);

    public static final Serializer serializer = new Serializer();

    /**
     * An empty row filter that filters no rows, so it is always satisfied.
     */
    public static final RowFilter REJECT_NONE = new RowFilter(FilterElement.REJECT_NONE, false, IndexHints.NONE, OptimizerOptions.NONE);

    /**
     * A row filter that filters all rows, so it can never be satisfied.
     * Used when the CQL restrictions are detected to be trivially unsatisfiable,
     * for example for {@code x < 1 AND x > 2}.
     */
    public static final RowFilter REJECT_ALL = new RowFilter(FilterElement.REJECT_ALL, false, IndexHints.NONE, OptimizerOptions.NONE)
    {
        @Override
        public UnfilteredPartitionIterator filter(UnfilteredPartitionIterator partitions, long nowInSec)
        {
            partitions.close();
            return EmptyIterators.unfilteredPartition(partitions.metadata());
        }

        @Override
        public PartitionIterator filter(PartitionIterator partitions, TableMetadata metadata, long nowInSec)
        {
            partitions.close();
            return EmptyIterators.partition();
        }

        @Override
        public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            return false;
        }

        @Override
        public boolean isUnsatisfiable()
        {
            return true;
        }
    };

    /** How long a node below DS 10 that refused a filter counts for its keyspace (see {@link #markPeersBelowDS10}). */
    private static final long PEER_MARK_VALIDITY_NANOS = TimeUnit.SECONDS.toNanos(1);

    /** When the last refusal mark of each keyspace expires (see {@link #markPeersBelowDS10}). */
    private static final ConcurrentMap<String, Long> peerMarks = new ConcurrentHashMap<>();

    public static final String DATASTAX_ONLY_FEATURE_ERROR =
    "%s is not supported while the query can contact nodes on a messaging version below DS 10, such as Apache " +
    "Cassandra nodes";

    public static final String DATASTAX_23_FEATURE_ERROR =
    "%s is not supported while the query can contact nodes on a messaging version without it, because nodes %s do not support it";

    public static final String SAI_EXCLUSION = "A != or NOT IN that SAI filters";
    public static final String SAI_NON_STRICT_OPERATOR =
    "The %s operator in an intersection that SAI filters for a read that needs replica reconciliation";
    public static final String FROZEN_COLLECTION_ELEMENT_RESTRICTION =
    "A CONTAINS or CONTAINS KEY on a frozen collection that SAI filters";

    public final FilterElement root;
    /** The first one, whose index is used for the query. Only a disjunction can have others. */
    @Nullable
    public final CustomExpression customExpression;
    public final IndexHints indexHints;
    public final OptimizerOptions optimizerOptions;
    public final BM25Options bm25Options;
    // Null on ordinary reads, empty on the first page of a sorted read.
    @Nullable
    public final ByteBuffer orderingCursor;
    // computed on first use, as reads ask for it for each partition
    private Boolean hasStaticExpression;
    private final boolean needsReconciliation;

    /**
     * Whether replicas may relax this filter if it needs reconciliation and intersects mutable columns (see
     * {@link #isStrict()}). Coordinators clear it unless non-strict replica filtering is enabled or the nodes the read
     * can contact may include some below DS 10 (see {@link #withReplicaFilteringStrictness}). It isn't serialized:
     * filters received from other nodes have it, and the replica decides whether their coordinator lets it relax them
     * (see {@link org.apache.cassandra.db.ReadCommand#isStrictFilteringRequired()}).
     */
    private final boolean relaxable;

    // computed on first use, as reads ask for it several times
    private Boolean isMutableIntersection;

    protected RowFilter(FilterElement root, boolean needsReconciliation, IndexHints indexHints, OptimizerOptions optimizerOptions)
    {
        this(root, needsReconciliation, true, indexHints, optimizerOptions, BM25Options.NONE, null);
    }

    private RowFilter(FilterElement root, boolean needsReconciliation, boolean relaxable, IndexHints indexHints,
                      OptimizerOptions optimizerOptions, BM25Options bm25Options, @Nullable ByteBuffer orderingCursor)
    {
        this(root, needsReconciliation, relaxable, indexHints, optimizerOptions, bm25Options, orderingCursor, root.customExpression());
    }

    private RowFilter(FilterElement root, boolean needsReconciliation, boolean relaxable, IndexHints indexHints,
                      OptimizerOptions optimizerOptions, BM25Options bm25Options, @Nullable ByteBuffer orderingCursor,
                      @Nullable CustomExpression customExpression)
    {
        this.customExpression = customExpression;
        this.root = root;
        this.needsReconciliation = needsReconciliation;
        this.relaxable = relaxable;
        this.indexHints = indexHints;
        this.optimizerOptions = optimizerOptions;
        this.bm25Options = bm25Options;
        this.orderingCursor = orderingCursor;
    }

    private RowFilter with(FilterElement root, boolean needsReconciliation, boolean relaxable)
    {
        CustomExpression custom = root == this.root ? customExpression : root.customExpression();
        return new RowFilter(root, needsReconciliation, relaxable, indexHints, optimizerOptions, bm25Options, orderingCursor, custom);
    }

    /**
     * An index can order the rows by the expression that selects them. The facets only need the selection.
     */
    public RowFilter withoutOrder()
    {
        // the order by a vector that the expression has is in the filter as well
        if (customExpression == null || root.size() != (customExpression.isOrdered() && hasANN() ? 2 : 1))
            return this;
        CustomExpression selection = customExpression.withoutOrder();
        return selection == customExpression ? this : with(new FilterElement(false, List.of(selection), List.of()), needsReconciliation, relaxable);
    }

    public RowFilter withBM25Options(BM25Options options)
    {
        if (options == bm25Options || isUnsatisfiable())
            return this;
        return new RowFilter(root, needsReconciliation, relaxable, indexHints, optimizerOptions, options, orderingCursor, customExpression);
    }

    public RowFilter withOrderingCursor(ByteBuffer cursor)
    {
        return new RowFilter(root, needsReconciliation, relaxable, indexHints, optimizerOptions, bm25Options, cursor, customExpression);
    }

    /**
     * Returns the ordering by the values of a column, or of its {@code NORMALIZED} ones, or {@code null} if there is none.
     */
    @Nullable
    public Expression scalarOrdering()
    {
        for (Expression expression : root.expressions())
            if (expression.isOrderingExpression() && expression.operator != Operator.ANN && expression.operator != Operator.BM25
                && expression.operator != Operator.GEO_ORDER)
                return expression;
        return null;
    }

    public static RowFilter none()
    {
        return REJECT_NONE;
    }

    public FilterElement root()
    {
        return root;
    }

    /**
     * @return all the expressions in this filter expression tree by traversing it in pre-order
     */
    public List<Expression> expressions()
    {
        return root.traversedExpressions();
    }

    /**
     * Rejects this filter if it has a part that only DataStax nodes read the same way (see {@link
     * #dataStaxOnlyFeature()}) while a node that the read can contact is, or may be, on a messaging version below
     * {@link MessagingService#VERSION_DS_10}: known to be below it, or alive with an unknown version. LIKE has its own
     * gate, and so do JSON indexes. A part that needs DS 23 (see {@link #dataStax23Feature()}) is also rejected while such a node doesn't
     * support it. At NODE_LOCAL only this node's own version counts; otherwise this doesn't know whether the query is
     * sent to other nodes, so queries that only run locally are rejected too. A filter that matches no row is accepted,
     * as its query reads nothing.
     *
     * @param filteredBySAI whether the replicas filter the read with SAI (see {@link #dataStaxOnlyFeature(boolean)})
     * @throws InvalidRequestException if this filter uses a DataStax-only feature and such a node may be contacted
     */
    public void validateForPeers(String keyspace, ConsistencyLevel consistency, boolean filteredBySAI)
    {
        if (root.isAlwaysSatisfied()
            || root.isUnsatisfiable()
            || (DatabaseDescriptor.getNewFeaturePeerVersionCheck() == Config.NewFeaturePeerVersionCheck.none
                && MessagingService.featureVersion() >= MessagingService.VERSION_DS_23))
            return;

        if (customExpression != null)
        {
            for (Expression expression : expressions())
            {
                if (expression.isCustom())
                    ((CustomExpression) expression).validateForPeers(keyspace, consistency);
            }
        }

        // going through the filter is cheaper than checking the peers
        String feature = dataStaxOnlyFeature(false, filteredBySAI);
        if (feature != null && mayHavePeersBelowDS10(keyspace, consistency))
            throw new InvalidRequestException(String.format(DATASTAX_ONLY_FEATURE_ERROR, feature));

        feature = dataStax23Feature();
        if (feature != null)
        {
            Set<InetAddressAndPort> unsupported =
                DataStaxFeatureSupport.nodesNotSupportingInAnyMode(keyspace, consistency, MessagingService::supportsDataStax23Features);
            if (!unsupported.isEmpty())
                throw new InvalidRequestException(String.format(DATASTAX_23_FEATURE_ERROR, feature, unsupported));
        }
    }

    /**
     * Returns a description of a part of this filter that only nodes whose messaging version {@link
     * MessagingService#supportsDataStax23Features} evaluate as this one, or {@code null} if it has none.
     */
    @Nullable
    private String dataStax23Feature()
    {
        String feature = optionsFeature();
        if (feature != null)
            return feature;

        if (root.hasPartitionKeyUnderDisjunction())
            return "A partition key restriction under OR";

        for (Expression expression : expressions())
        {
            feature = Expression.dataStax23Feature(expression);
            if (feature != null)
                return feature;
        }
        return null;
    }

    /**
     * Same as {@link #dataStax23Feature()}, but only for what isn't part of the expressions. Other nodes couldn't read
     * the rest of the message, so it's never sent to them.
     */
    @Nullable
    private String optionsFeature()
    {
        if (orderingCursor != null)
            return "Paging a query ordered by SAI";
        if (bm25Options.isDisjunctive())
            return "A BM25 search with the operator OR or a minimum_should_match";
        if (bm25Options.type() != BM25Options.Type.BEST_FIELDS_PER_WORD)
            return "A BM25 search with type " + bm25Options.type().cqlName;
        if (bm25Options.tieBreaker() > 0.0f)
            return "A BM25 search with tie_breaker";
        if (bm25Options.hasFuzziness())
            return "A BM25 search with fuzziness";
        if (bm25Options.isPrefix())
            return "A BM25 search with prefix";
        return null;
    }

    /**
     * Whether this node, or a node of the given keyspace that a read at the given consistency level can contact (see
     * {@link DataStaxFeatureSupport#nodesNotSupportingInAnyMode}), is or may be below DS 10, as the DSE nodes are.
     */
    private static boolean mayHavePeersBelowDS10(String keyspace, ConsistencyLevel consistency)
    {
        return MessagingService.featureVersion() < MessagingService.VERSION_DS_10
               || !DataStaxFeatureSupport.nodesNotSupportingInAnyMode(keyspace, consistency, version -> version >= MessagingService.VERSION_DS_10).isEmpty()
               || (consistency != ConsistencyLevel.NODE_LOCAL && isMarkedBelowDS10(keyspace));
    }

    /**
     * Counts a node below DS 10 for every scope of the given keyspace but NODE_LOCAL for a second, whatever its
     * endpoints say: the node that refused a filter may be one they don't show, such as a pending replacement.
     */
    private static void markPeersBelowDS10(String keyspace)
    {
        peerMarks.put(keyspace, nanoTime() + PEER_MARK_VALIDITY_NANOS);
    }

    private static boolean isMarkedBelowDS10(String keyspace)
    {
        Long expiresAtNanos = peerMarks.get(keyspace);
        if (expiresAtNanos == null)
            return false;

        if (nanoTime() - expiresAtNanos < 0)
            return true;

        peerMarks.remove(keyspace, expiresAtNanos);
        return false;
    }

    /**
     * The exception a serializer throws when the filter has the given DataStax-only feature, which a node on the given
     * messaging version can't read (see {@link #validateForPeers}).
     */
    private static IncompatibleMessagingVersionException incompatibleVersion(int version, String feature)
    {
        return serializationRefused(version, String.format(DATASTAX_ONLY_FEATURE_ERROR, feature));
    }

    private static IncompatibleMessagingVersionException serializationRefused(int version, String reason)
    {
        String message = String.format("Cannot serialize a row filter for messaging version %d: %s", version, reason);
        return new IncompatibleMessagingVersionException(message);
    }

    /**
     * Returns a description of the first part of this filter that nodes on a messaging version below
     * {@link MessagingService#VERSION_DS_10}, such as Apache Cassandra 5.0 nodes, can't deserialize or evaluate the
     * same way, or {@code null} if there is none: see {@link Expression#dataStaxOnlyFeature(Expression)}, plus
     * disjunctions (OR) and nested restrictions, which aren't serialized for those nodes.
     */
    @Nullable
    public String dataStaxOnlyFeature()
    {
        return dataStaxOnlyFeature(false);
    }

    /**
     * Same as {@link #dataStaxOnlyFeature()}, plus, for a read that SAI filters, the restrictions that the SAI of
     * Apache Cassandra 5.0 nodes drops or refuses: a != (which NOT IN is sent as) with a restriction that selects one of
     * their indexes (see {@link #selectsIndexBelowDS10}), as their index query plan ignores it, an IN in a filter that
     * they relax (see {@link #isRelaxedBelowDS10()}), and a CONTAINS or CONTAINS KEY on a frozen collection, which
     * their SAI compares with the whole collection, or refuses. Without a restriction that selects one of their
     * indexes, they apply the filter without SAI, strictly, so a filter with a != is refused too if it needs
     * reconciliation and intersects mutable columns, as they would miss the rows whose columns only match once
     * reconciled, and a frozen collection CONTAINS is refused although they would apply it.
     *
     * @param filteredBySAI whether the replicas filter the read with SAI
     */
    @Nullable
    public String dataStaxOnlyFeature(boolean filteredBySAI)
    {
        return dataStaxOnlyFeature(true, filteredBySAI);
    }

    @Nullable
    private String dataStaxOnlyFeature(boolean includeLike, boolean filteredBySAI)
    {
        String feature = root.dataStaxOnlyFeature(includeLike);
        if (feature != null || !filteredBySAI)
            return feature;

        boolean hasNotEquals = false;
        boolean selectsIndex = false;
        for (Expression expression : expressions())
        {
            Operator operator = expression.operator();
            if ((operator == Operator.CONTAINS || operator == Operator.CONTAINS_KEY)
                && TypeUtil.isFrozenCollection(expression.column.type))
                return FROZEN_COLLECTION_ELEMENT_RESTRICTION;

            if (operator == Operator.NEQ)
                hasNotEquals = true;
            else if (!selectsIndex)
                selectsIndex = selectsIndexBelowDS10(expression);
        }
        if (hasNotEquals && (selectsIndex || (needsReconciliation && isMutableIntersection())))
            return SAI_EXCLUSION;

        if (isRelaxedBelowDS10())
        {
            for (Expression expression : expressions())
            {
                if (expression.operator() == Operator.IN)
                    return String.format(SAI_NON_STRICT_OPERATOR, Operator.IN);
            }
        }
        return null;
    }

    /**
     * Whether the SAI of Apache Cassandra 5.0 nodes may select an index for the given expression: its operator is one
     * that their SAI serves, and its column has an SAI index. The target of the index isn't checked, which errs on the
     * side of refusing.
     */
    private static boolean selectsIndexBelowDS10(Expression expression)
    {
        Operator operator = expression.operator();
        if (operator == null)
            return false;

        switch (operator)
        {
            case EQ:
            case LT:
            case LTE:
            case GT:
            case GTE:
            case CONTAINS:
            case CONTAINS_KEY:
            case ANN:
            case ANALYZER_MATCHES: // sent as = (see Expression.Serializer#wireOperator)
                break;
            default:
                return false;
        }

        ColumnMetadata column = expression.column;
        TableMetadata table = Schema.instance.getTableMetadata(column.ksName, column.cfName);
        if (table == null)
            return true;

        for (Index index : IndexRegistry.obtain(table).listIndexes())
        {
            if (index instanceof StorageAttachedIndex && index.dependsOn(column))
                return true;
        }
        return false;
    }

    /**
     * Whether nodes below DS 10 may relax this filter, whatever the coordinator says: for a read that needs
     * reconciliation, if it restricts a static column and something else, or has several restrictions on non-key
     * columns. Apache Cassandra 5.0 releases count either as an intersection of mutable columns, some of them even
     * when the restrictions are on the same column.
     */
    private boolean isRelaxedBelowDS10()
    {
        if (!needsReconciliation)
            return false;

        List<Expression> expressions = expressions();
        int nonKeyRestrictions = 0;
        for (Expression expression : expressions)
        {
            if (expression.column.isStatic() && expressions.size() > 1)
                return true;
            if (!expression.column.isPrimaryKeyColumn() && ++nonKeyRestrictions > 1)
                return true;
        }
        return false;
    }

    /**
     * Whether a read of this filter must name the indexes its analyzers come from, as it has an expression with an
     * analyzer and may contact nodes below DS 10 (see {@link #mayHavePeersBelowDS10}): the analyzer isn't serialized,
     * and Apache Cassandra 5.0 nodes only apply that of their index when the read names it, comparing raw values
     * otherwise. The consistency level isn't known where the read is made, so every node of the keyspace counts.
     */
    public boolean requiresIndexBelowDS10(String keyspace)
    {
        return root.hasAnalyzer() && mayHavePeersBelowDS10(keyspace, ConsistencyLevel.ALL);
    }

    /**
     * @return {@code true} if this filter has an expression that only an index can evaluate (see
     * {@link Expression#requiresIndex()}), {@code false} otherwise.
     */
    public boolean requiresIndex()
    {
        return root.requiresIndex(false);
    }

    /**
     * @return {@code true} if this filter has an expression with an operator that only an index can evaluate (see
     * {@link Operator#requiresIndex()}), {@code false} otherwise. Unlike {@link #requiresIndex()}, this includes an
     * analyzer match with an analyzer, which the filter could evaluate.
     */
    public boolean hasIndexOnlyOperator()
    {
        return root.requiresIndex(true);
    }

    /**
     * @return {@code true} if this filter contains any expression with an ANN operator, {@code false} otherwise.
     */
    public boolean hasANN()
    {
        for (Expression expression : root.expressions()) // ANN expressions are always on the first tree level
        {
            if (expression.operator == Operator.ANN)
                return true;
        }
        return false;
    }

    /**
     * @return {@code true} if this filter contains any expression with an ordering expression, {@code false} otherwise.
     */
    public boolean hasOrdering()
    {
        for (Expression expression : root.expressions()) // ordering expressions are always on the first tree level
        {
            if (expression.isOrderingExpression())
                return true;
        }
        return false;
    }

    /**
     * Returns a copy of this {@link RowFilter} with ordering expressions removed
     */
    public RowFilter withoutOrderingExpressions()
    {
        return restrict(e -> !e.isOrderingExpression());
    }

    /**
     * @return the {@link ANNOptions} of the ANN expression in this filter, or {@link ANNOptions#NONE} if there is
     * no ANN expression.
     */
    public ANNOptions annOptions()
    {
        for (Expression expression : root.expressions()) // ANN expressions are always on the first tree level
        {
            if (expression.operator == Operator.ANN)
                return expression.annOptions();
        }
        return ANNOptions.NONE;
    }

    /**
     * @return {@code true} if this filter contains any disjunction, {@code false} otherwise.
     */
    public boolean containsDisjunctions()
    {
        return root.containsDisjunctions();
    }

    /**
     * @return true if this filter belongs to a read that requires reconciliation at the coordinator
     * @see StatementRestrictions#getRowFilter(IndexRegistry, QueryOptions, ClientState, SelectOptions)
     */
    public boolean needsReconciliation()
    {
        return needsReconciliation;
    }

    /**
     * @return this filter for a read that doesn't need reconciliation at the coordinator, such as a top-K read whose
     * consistency level has been downgraded to ONE/LOCAL_ONE
     */
    public RowFilter withoutReconciliation()
    {
        return needsReconciliation ? with(root, false, relaxable) : this;
    }

    /**
     * If this filter belongs to a read that requires reconciliation at the coordinator, and it contains an intersection
     * on two or more non-key (and therefore mutable) columns, we cannot strictly apply it to local, unrepaired rows.
     * When this occurs, we must downgrade the intersection of expressions to a union and leave the coordinator to
     * filter strictly before sending results to the client. Replicas filter strictly anyway if the coordinator doesn't
     * let them relax the filter (see {@link #withReplicaFilteringStrictness(String, ConsistencyLevel)}).
     *
     * @return true if replicas apply this filter strictly
     *
     * @see <a href="https://issues.apache.org/jira/browse/CASSANDRA-19018">CASSANDRA-19018</a>
     */
    public boolean isStrict()
    {
        return !needsReconciliation || !relaxable || !isMutableIntersection();
    }

    /**
     * Returns this filter for a coordinator, which lets replicas relax it (see {@link #isStrict()}) only if non-strict
     * replica filtering is enabled (see {@link DatabaseDescriptor#getSAINonStrictReplicaFilteringEnabled()}), or while
     * the read may contact nodes on a messaging version below DS 10, such as Apache Cassandra nodes, whose replicas
     * relax it whatever the coordinator says. The decision is made once for the read, and its commands carry it. A
     * filter made strict can't be sent to such a node (see {@link Serializer#serialize}).
     *
     * @param keyspace the keyspace of the queried table
     * @param consistency the consistency level of the read
     * @return this filter, or a copy of it that replicas apply strictly
     */
    public RowFilter withReplicaFilteringStrictness(String keyspace, ConsistencyLevel consistency)
    {
        if (isStrict()
            || DatabaseDescriptor.getSAINonStrictReplicaFilteringEnabled()
            || mayHavePeersBelowDS10(keyspace, consistency))
            return this;

        return with(root, needsReconciliation, false);
    }

    /**
     * Returns a copy of this filter that replicas can relax, if the coordinator made it strict and the read can contact
     * nodes below DS 10, which refuse it (see {@link Serializer#serialize}), or {@code null}.
     *
     * @param keyspace the keyspace of the queried table
     * @param consistency the consistency level of the read
     * @return a copy of this filter that replicas can relax, or {@code null}
     */
    @Nullable
    public RowFilter relaxableForPeersBelowDS10(String keyspace, ConsistencyLevel consistency)
    {
        if (relaxable || !needsReconciliation || !isMutableIntersection()
            || !mayHavePeersBelowDS10(keyspace, consistency))
            return null;

        return with(root, needsReconciliation, true);
    }

    /**
     * @return true if this filter contains an intersection on either any static column, two regular mutable
     *         columns, or multiple expressions against the same multi-cell collection column. The branches of a
     *         disjunction aren't intersected.
     */
    public boolean isMutableIntersection()
    {
        Boolean cached = isMutableIntersection;
        if (cached == null)
            isMutableIntersection = cached = isMutableIntersection(root, false);
        return cached;
    }

    /**
     * Like {@link #isMutableIntersection()}, but several comparisons of one map entry count as one, as they are on a
     * single cell. Replicas don't make this difference when they relax a filter (see {@link #isStrict()}).
     */
    public boolean isMutableCellIntersection()
    {
        return isMutableIntersection(root, true);
    }

    private static boolean isMutableIntersection(FilterElement element, boolean groupMapEntries)
    {
        for (FilterElement child : element.children())
        {
            if (isMutableIntersection(child, groupMapEntries))
                return true;
        }
        if (element.isDisjunction())
            return false;

        // a conjunction intersects its expressions and its disjunctions, each with the columns of all its branches
        List<List<Expression>> parts = new ArrayList<>();
        for (Expression e : element.expressions())
            parts.add(Collections.singletonList(e));
        for (FilterElement child : element.children())
            parts.add(child.traversedExpressions());

        Set<Object> cells = new HashSet<>();
        int mutableParts = 0;
        for (List<Expression> part : parts)
        {
            boolean mutable = false;
            Set<ColumnMetadata> partColumns = new HashSet<>();
            for (Expression e : part)
            {
                if (e.column.isStatic() && parts.size() > 1)
                    return true;

                if (!e.column.isPrimaryKeyColumn())
                {
                    if (groupMapEntries && e.column.type.isMultiCell() && e instanceof MapComparisonExpression)
                        cells.add(Pair.create(e.column, ((MapComparisonExpression) e).key));
                    // A frozen collection is a single cell, so this doesn't apply to it.
                    else if (partColumns.add(e.column) && !cells.add(e.column) && e.column.type.isMultiCell())
                        return true;
                    mutable = true;
                }
            }
            if (mutable)
                mutableParts++;
        }
        return mutableParts > 1 && cells.size() > 1;
    }

    /**
     * Checks if only a row can match this filter, because it has expressions on clustering or regular columns that can't
     * be avoided. If not, a partition can match with no rows, as it does for {@code s = 1 OR v = 2} if {@code s} is a
     * static column.
     * @return {@code true} if a partition with no rows can't match this filter, {@code false} otherwise.
     */
    public boolean needsMatchingRow()
    {
        return root.needsMatchingRow();
    }

    /**
     * Whether a replica can return a partition without matching rows as its static row alone, for its coordinator to
     * reconcile, if the read asks for it (see {@link org.apache.cassandra.db.ReadCommand#returnsStaticCandidates()}).
     * <p>
     * For a read that needs reconciliation, a row can match with the static row of another replica, and replica
     * filtering protection only reads the replicas that are silent for the static row, or whose static row is
     * stricter, for partitions that some replica returned. A replica that drops a partition whose static row satisfies
     * a static expression, because none of its rows in the command's slice match, can leave no replica returning it,
     * e.g. on the page after the last matching row of the replica that has the static value. Filters that can match a
     * partition with no rows aren't relaxed (see {@link #needsMatchingRow()}), as such a partition is a match for them.
     */
    public boolean canReturnStaticCandidates()
    {
        return needsReconciliation() && hasStaticExpression() && needsMatchingRow();
    }

    /**
     * The expressions on partition key columns at the top level of this filter, which every partition it selects
     * satisfies, as they are the same on every replica.
     */
    private List<Expression> topLevelPartitionKeyExpressions()
    {
        List<Expression> expressions = new ArrayList<>();
        if (!root.isDisjunction())
        {
            for (Expression e : root.expressions())
                if (e.column().isPartitionKey())
                    expressions.add(e);
        }
        return expressions;
    }

    private List<Expression> staticExpressions()
    {
        List<Expression> expressions = new ArrayList<>();
        for (Expression e : expressions())
            if (e.column().isStatic())
                expressions.add(e);
        return expressions;
    }

    /**
     * Returns the given unfiltered partition as its partition deletion and static row alone, for when it has no
     * matching rows, if the static row has live data and satisfies one of the given static expressions, and the
     * partition key satisfies the given partition key expressions, or {@code null}. The coordinator holds the
     * partitions whose merged static row has no live data until it reaches one that has some, so a static row with
     * only deletions isn't returned. Like the rows that don't match, the markers are left out.
     */
    @Nullable
    private static UnfilteredRowIterator staticRowOrNull(UnfilteredRowIterator partition,
                                                         Row staticRow,
                                                         List<Expression> staticExpressions,
                                                         List<Expression> partitionKeyExpressions,
                                                         TableMetadata metadata,
                                                         long nowInSec)
    {
        if (!staticRow.hasLiveData(nowInSec, metadata.rowPurger()))
            return null;

        for (Expression e : partitionKeyExpressions)
            if (!e.isSatisfiedBy(metadata, partition.partitionKey(), staticRow, nowInSec))
                return null;

        for (Expression e : staticExpressions)
        {
            if (e.isSatisfiedBy(metadata, partition.partitionKey(), staticRow, nowInSec))
                return UnfilteredRowIterators.noRowsIterator(metadata,
                                                             partition.partitionKey(),
                                                             staticRow,
                                                             partition.partitionLevelDeletion(),
                                                             partition.isReverseOrder());
        }
        return null;
    }

    /**
     * @param staticCandidates whether to return partitions without matching rows as their static row alone (see
     *                         {@link #canReturnStaticCandidates()}), only for unfiltered partitions
     */
    protected Transformation<BaseRowIterator<?>> filter(TableMetadata metadata, long nowInSec, boolean staticCandidates)
    {
        List<Expression> staticCandidateExpressions = staticCandidates ? staticExpressions() : null;
        List<Expression> partitionKeyExpressions = staticCandidates ? topLevelPartitionKeyExpressions() : null;

        // Splitting the tree in a partition level part and a row level part that must both pass is only valid when no
        // disjunction spans both levels: for "s = 1 OR v = 2" a row can match without its partition matching.
        final boolean evaluateWholeTree = root.hasDisjunctionAcrossLevels();
        FilterElement partitionLevelOperation = evaluateWholeTree ? null : root.partitionLevelTree();
        FilterElement rowLevelOperation = evaluateWholeTree ? null : root.rowLevelTree();

        final boolean filterNonStaticColumns = root.hasRowLevelExpression();

        return new Transformation<>()
        {
            DecoratedKey pk;
            Row staticRow;
            // Whether the partition matches regardless of its rows. If so, a partition with no rows is a match.
            boolean partitionMatches;

            @Override
            protected BaseRowIterator<?> applyToPartition(BaseRowIterator<?> partition)
            {
                pk = partition.partitionKey();
                // purged as the rows are, unless the read needs reconciliation: then the expressions skip dead cells
                staticRow = partition.staticRow();
                if (!needsReconciliation())
                {
                    staticRow = staticRow.purge(DeletionPurger.PURGE_ALL, nowInSec, metadata.rowPurger());
                    if (staticRow == null)
                        staticRow = Rows.EMPTY_STATIC_ROW;
                }

                partitionMatches = evaluateWholeTree
                                           ? root.isSatisfiedBy(metadata, pk, null, staticRow, nowInSec)
                                           : partitionLevelOperation.isSatisfiedBy(metadata, pk, staticRow, nowInSec);

                // Short-circuit all partitions that won't match based on static and partition keys
                if (!evaluateWholeTree && !partitionMatches)
                {
                    UnfilteredRowIterator candidate = staticCandidate(partition);
                    partition.close();
                    return candidate;
                }

                BaseRowIterator<?> iterator = partition instanceof UnfilteredRowIterator
                                              ? Transformation.apply((UnfilteredRowIterator) partition, this)
                                              : Transformation.apply((RowIterator) partition, this);

                // If needsMatchingRow(), partitionMatches is false with the whole tree evaluated, as all the ways to
                // match have a row level expression. So this agrees with what the row counter does.
                boolean emptyPartitionMatches = evaluateWholeTree && partitionMatches;
                if (filterNonStaticColumns && !emptyPartitionMatches && !iterator.hasNext())
                {
                    UnfilteredRowIterator candidate = staticCandidate(partition);
                    iterator.close();
                    return candidate;
                }

                return iterator;
            }

            @Nullable
            private UnfilteredRowIterator staticCandidate(BaseRowIterator<?> partition)
            {
                return staticCandidateExpressions == null
                       ? null
                       : staticRowOrNull((UnfilteredRowIterator) partition, staticRow, staticCandidateExpressions,
                                         partitionKeyExpressions, metadata, nowInSec);
            }

            @Override
            public Row applyToRow(Row row)
            {
                // If we purge deletions when reconciliation is required, we hide information replica filtering
                // protection would require to filter rows that are no longer matches are the coordinator.
                Row purged = needsReconciliation() ? row : row.purge(DeletionPurger.PURGE_ALL, nowInSec, metadata.rowPurger());

                if (purged == null)
                    return null;

                if (!evaluateWholeTree)
                    return rowLevelOperation.isSatisfiedBy(metadata, pk, purged, nowInSec) ? row : null;

                // The tree only combines expressions with AND and OR, so satisfying more expressions can't make it stop
                // matching. It matches with all the row level expressions unsatisfied, so it matches every row. This is
                // also true with negative operators (!=, NOT IN, NOT CONTAINS): they are within the expressions.
                if (partitionMatches)
                    return row;

                return root.isSatisfiedBy(metadata, pk, purged, staticRow, nowInSec) ? row : null;
            }
        };
    }

    /**
     * Removes the partitions with no live rows whose static row doesn't match, if this filter is such that others could
     * match with no rows. The row counter and the CQL layer can't tell them apart.
     * <p>
     * This is to be applied to the results of this filter, or of the indexes. They can contain range tombstones, and
     * dead rows that satisfy a restriction on the clustering. They need to be removed with their partition or not at
     * all, as replica filtering protection asks a replica again only for the partitions and rows that it didn't return.
     * A read that doesn't need reconciliation drops them as it reads them, instead of holding them until a live row.
     *
     * @param iter the filtered iterator
     * @param nowInSec the time of query in seconds.
     * @return the iterator without those partitions.
     */
    public UnfilteredPartitionIterator withoutUnsatisfiedEmptyPartitions(UnfilteredPartitionIterator iter,
                                                                         long nowInSec)
    {
        if (!root.hasDisjunctionAcrossLevels() || needsMatchingRow())
            return iter;

        TableMetadata metadata = iter.metadata();
        return Transformation.apply(iter, new Transformation<>()
        {
            @Override
            @Nullable
            protected UnfilteredRowIterator applyToPartition(UnfilteredRowIterator partition)
            {
                if (partition.staticRow().isEmpty() ||
                    root.isSatisfiedBy(metadata, partition.partitionKey(), null, partition.staticRow(), nowInSec))
                    return partition;

                if (!needsReconciliation())
                {
                    UnfilteredRowIterator live = Transformation.apply(partition, new Transformation<UnfilteredRowIterator>()
                    {
                        @Override
                        protected Row applyToRow(Row row)
                        {
                            return row.hasLiveData(nowInSec, metadata.rowPurger()) ? row : null;
                        }

                        @Override
                        protected RangeTombstoneMarker applyToMarker(RangeTombstoneMarker marker)
                        {
                            return null;
                        }
                    });
                    if (live.hasNext())
                        return live;
                    live.close();
                    return null;
                }

                List<Unfiltered> head = new ArrayList<>();
                while (partition.hasNext())
                {
                    Unfiltered unfiltered = partition.next();
                    head.add(unfiltered);
                    if (unfiltered.isRow() && ((Row) unfiltered).hasLiveData(nowInSec, metadata.rowPurger()))
                        return new PrependingUnfilteredRowIterator(head, partition);
                }
                partition.close();
                return null;
            }
        });
    }

    /**
     * Filters the provided iterator so that only the row satisfying the expression of this filter
     * are included in the resulting iterator.
     *
     * @param iter the iterator to filter
     * @param nowInSec the time of query in seconds.
     * @return the filtered iterator.
     */
    public UnfilteredPartitionIterator filter(UnfilteredPartitionIterator iter, long nowInSec)
    {
        return filter(iter, nowInSec, false);
    }

    /**
     * Filters the provided iterator so that only the row satisfying the expression of this filter
     * are included in the resulting iterator.
     *
     * @param iter the iterator to filter
     * @param nowInSec the time of query in seconds.
     * @param staticCandidates whether to return partitions without matching rows as their static row alone (see
     *                         {@link #canReturnStaticCandidates()})
     * @return the filtered iterator.
     */
    public UnfilteredPartitionIterator filter(UnfilteredPartitionIterator iter, long nowInSec, boolean staticCandidates)
    {
        return root.isEmpty() ? iter : Transformation.apply(iter, filter(iter.metadata(), nowInSec, staticCandidates));
    }

    /**
     * Filters the provided iterator so that only the row satisfying the expression of this filter
     * are included in the resulting iterator.
     *
     * @param iter the iterator to filter
     * @param nowInSec the time of query in seconds.
     * @return the filtered iterator.
     */
    public PartitionIterator filter(PartitionIterator iter, TableMetadata metadata, long nowInSec)
    {
        return root.isEmpty() ? iter : Transformation.apply(iter, filter(metadata, nowInSec, false));
    }

    /**
     * Whether the provided row in the provided partition satisfies this filter.
     *
     * @param metadata the table metadata.
     * @param partitionKey the partition key for partition to test.
     * @param row the row to test.
     * @param nowInSec the current time in seconds (to know what is live and what isn't).
     * @return {@code true} if {@code row} in partition {@code partitionKey} satisfies this row filter.
     */
    public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
    {
        // We purge all tombstones as the expressions isSatisfiedBy methods expects it
        Row purged = row.purge(DeletionPurger.PURGE_ALL, nowInSec, metadata.rowPurger());
        if (purged == null)
            return root.isEmpty();

        return root.isSatisfiedBy(metadata, partitionKey, purged, nowInSec);
    }

    /**
     * Returns true if all the expressions that every matching row must satisfy and that apply to the partition key are
     * satisfied by the given key, false otherwise. Expressions under a disjunction are not required, so they are
     * ignored.
     */
    public boolean partitionKeyRestrictionsAreSatisfiedBy(DecoratedKey key, AbstractType<?> keyValidator)
    {
        for (Expression e : root.requiredExpressions())
        {
            if (!e.column.isPartitionKey())
                continue;

            ByteBuffer value = keyValidator instanceof CompositeType
                             ? ((CompositeType) keyValidator).split(key.getKey())[e.column.position()]
                             : key.getKey();

            if (!e.isSatisfiedBy(e.column.type, value))
                return false;
        }
        return true;
    }

    /**
     * Returns true if all the expressions that every matching row must satisfy and that apply to the clustering key are
     * satisfied by the given Clustering, false otherwise. Expressions under a disjunction are not required, so they are
     * ignored.
     */
    public boolean clusteringKeyRestrictionsAreSatisfiedBy(Clustering<?> clustering)
    {
        for (Expression e : root.requiredExpressions())
        {
            if (!e.column.isClusteringColumn())
                continue;

            ByteBuffer value = clustering.bufferAt(e.column.position());

            if (!e.isSatisfiedBy(e.column.type, value))
                return false;
        }
        return true;
    }

    /**
     * Returns this filter but without the provided expression. This method *assumes* that the filter contains the
     * provided expression, and it looks in all the levels of the filter tree.
     */
    public RowFilter without(Expression expression)
    {
        assert root.contains(expression);
        if (root.size() == 1)
            return RowFilter.none();

        return with(root.filter(e -> !e.equals(expression)), needsReconciliation, relaxable);
    }

    public boolean hasNonKeyExpression()
    {
        for (Expression e : expressions())
            if (!e.column().isPrimaryKeyColumn())
                return true;

        return false;
    }

    public boolean hasStaticExpression()
    {
        Boolean cached = hasStaticExpression;
        if (cached == null)
            hasStaticExpression = cached = computeHasStaticExpression();
        return cached;
    }

    private boolean computeHasStaticExpression()
    {
        for (Expression e : expressions())
            if (e.column().isStatic())
                return true;

        return false;
    }

    /**
     * @return {@code true} if this filter has an expression on a static column or a partition key column
     */
    public boolean hasPartitionLevelExpression()
    {
        return root.hasPartitionLevelExpression();
    }

    /**
     * Returns a copy of this filter but without the first level expressions with the provided column and operator, and any
     * of the provided values. The expressions of a disjunction are kept, because the filter would mean something else
     * without one of them.
     */
    public RowFilter withoutFirstLevelExpressions(ColumnMetadata column, Operator operator, Set<ByteBuffer> values)
    {
        if (root.isDisjunction())
            return this;

        return restrictFirstLevel(e -> !e.column.equals(column) || e.operator() != operator || !values.contains(e.value));
    }

    /**
     * Returns a copy of this filter but without the first level expressions that follow from the provided bound of a
     * column, such as the bound itself. The expressions of a disjunction are kept, because the filter would mean
     * something else without one of them.
     *
     * @param operator the operator of the bound, which is one of {@code >}, {@code >=}, {@code <} and {@code <=}
     */
    public RowFilter withoutFirstLevelExpressionsImpliedBy(ColumnMetadata column, Operator operator, ByteBuffer bound)
    {
        if (root.isDisjunction())
            return this;

        return restrictFirstLevel(e -> !e.column.equals(column) || !isImpliedBy(e, operator, bound));
    }

    private static boolean isImpliedBy(Expression expression, Operator operator, ByteBuffer bound)
    {
        boolean isLower = operator == Operator.GT || operator == Operator.GTE;
        boolean isInclusive = operator == Operator.GTE || operator == Operator.LTE;
        boolean canIncludeBound;
        switch (expression.operator())
        {
            case GTE:
            case LTE:
                if (isLower != (expression.operator() == Operator.GTE))
                    return false;
                canIncludeBound = true;
                break;
            case GT:
            case LT:
                if (isLower != (expression.operator() == Operator.GT))
                    return false;
                canIncludeBound = !isInclusive;
                break;
            case NEQ:
                canIncludeBound = !isInclusive;
                break;
            default:
                return false;
        }
        if (expression.value == null)
            return false;

        int comparison = expression.column().type.compareForCQL(bound, expression.value);
        return comparison == 0 ? canIncludeBound : isLower == comparison > 0;
    }

    /**
     * Returns a copy of this filter but without the first level expressions that are satisfied by all the provided values
     * of the provided column, such as an IN with these values. The expressions of a disjunction are kept, because the
     * filter would mean something else without one of them.
     */
    public RowFilter withoutFirstLevelExpressionsSatisfiedBy(ColumnMetadata column, Set<ByteBuffer> values)
    {
        if (root.isDisjunction())
            return this;

        return restrictFirstLevel(e -> !e.column.equals(column) || !isSatisfiedByAll(e, values));
    }

    private static boolean isSatisfiedByAll(Expression expression, Set<ByteBuffer> values)
    {
        // the bounds of a slice can have a null
        if (values.contains(null))
            return false;

        AbstractType<?> type = expression.column().type;
        switch (expression.operator())
        {
            case IN:
                Set<ByteBuffer> inValues = new HashSet<>();
                ListType.getInstance(type.freeze(), false).getSerializer().forEach(expression.value, inValues::add);
                return inValues.containsAll(values);
            case EQ:
            case NEQ:
            case LT:
            case LTE:
            case GT:
            case GTE:
                for (ByteBuffer value : values)
                    if (!expression.operator().isSatisfiedBy(type, value, expression.value))
                        return false;
                return true;
            default:
                return false;
        }
    }

    /**
     * @return this filter pruning all its disjunction branches
     */
    public RowFilter withoutDisjunctions()
    {
        return with(root.withoutDisjunctions(), needsReconciliation, relaxable);
    }

    /**
     * Returns this filter with the provided expression added in conjunction with its root.
     */
    public RowFilter withUserExpression(UserExpression expression)
    {
        if (isUnsatisfiable())
            return this;

        FilterElement conjunction;
        if (root.isDisjunction())
        {
            conjunction = new FilterElement(false, Collections.singletonList(expression), Collections.singletonList(root));
        }
        else
        {
            List<Expression> expressions = new ArrayList<>(root.expressions);
            expressions.add(expression);
            conjunction = new FilterElement(false, expressions, root.children);
        }
        return with(conjunction, needsReconciliation, relaxable);
    }

    public RowFilter restrict(Predicate<Expression> filter)
    {
        return with(root.filter(filter), needsReconciliation, relaxable);
    }

    public RowFilter restrictFirstLevel(Predicate<Expression> filter)
    {
        return with(root.filterFirstLevel(filter), needsReconciliation, relaxable);
    }

    public boolean isEmpty()
    {
        return root.isEmpty();
    }

    /**
     * @return {@code true} if this filter rejects all rows.
     */
    public boolean isUnsatisfiable()
    {
        return root.isUnsatisfiable();
    }

    @Override
    public String toString()
    {
        return toString(false);
    }

    /**
     * Returns a CQL representation of this row filter, which can be joined with other restrictions with AND.
     *
     * @return a CQL representation of this row filter
     */
    public String toCQLString(Redaction redaction)
    {
        String cql = root.toCQLString(redaction);
        return root.isDisjunction() && root.expressions.size() + root.children.size() > 1 ? '(' + cql + ')' : cql;
    }

    public String toString(boolean cql)
    {
        return root.toString(cql);
    }

    public static Builder builder(boolean needsReconciliation)
    {
        return new Builder(needsReconciliation, null, IndexHints.NONE);
    }

    public static Builder builder(boolean needsReconciliation, IndexRegistry indexRegistry)
    {
        return new Builder(needsReconciliation, indexRegistry, IndexHints.NONE);
    }

    public static Builder builder(IndexRegistry indexRegistry, IndexHints indexHints)
    {
        return new Builder(false, indexRegistry, indexHints, OptimizerOptions.NONE);
    }

    public static Builder builder(IndexRegistry indexRegistry, IndexHints indexHints, OptimizerOptions optimizerOptions)
    {
        return new Builder(false, indexRegistry, indexHints, optimizerOptions);
    }

    public static class Builder
    {
        private boolean hasCustomExpression;
        private FilterElement.Builder current = new FilterElement.Builder(false);
        boolean needsReconciliation = false;
        private final IndexRegistry indexRegistry;
        private final IndexHints indexHints;
        private final OptimizerOptions optimizerOptions;
        private BM25Options bm25OptionsOfDocuments = BM25Options.NONE;
        private int documentLimit = Integer.MAX_VALUE;
        private boolean countsDocuments;
        // the column of the last != and the index whose analyzer it uses, as a NOT IN adds a != per value
        private ColumnMetadata notEqualsColumn;
        private Optional<Index> notEqualsIndex;

        public Builder(boolean needsReconciliation, IndexRegistry indexRegistry, IndexHints indexHints)
        {
            this(needsReconciliation, indexRegistry, indexHints, OptimizerOptions.NONE);
        }

        public Builder(boolean needsReconciliation, IndexRegistry indexRegistry, IndexHints indexHints, OptimizerOptions optimizerOptions)
        {
            this.needsReconciliation = needsReconciliation;
            this.indexRegistry = indexRegistry;
            this.indexHints = indexHints;
            this.optimizerOptions = optimizerOptions;
        }

        /**
         * @param options for the words of a custom expression, which has them in its value, and not for those of a column
         */
        public Builder withDocumentOptions(BM25Options options, int limit, boolean countsDocuments)
        {
            this.documentLimit = limit;
            this.countsDocuments = countsDocuments;
            bm25OptionsOfDocuments = options;
            return this;
        }

        public int documentLimit()
        {
            return documentLimit;
        }

        public boolean countsDocuments()
        {
            return countsDocuments;
        }

        public BM25Options bm25OptionsOfDocuments()
        {
            return bm25OptionsOfDocuments;
        }

        public RowFilter build()
        {
            return build(current.build());
        }

        private RowFilter build(FilterElement root)
        {
            return new RowFilter(root, needsReconciliation, true, indexHints, optimizerOptions, BM25Options.NONE, null,
                                 hasCustomExpression ? root.customExpression() : null);
        }

        public RowFilter buildFromRestrictions(StatementRestrictions restrictions,
                                               TableMetadata table,
                                               QueryOptions options,
                                               ClientState state,
                                               ANNOptions annOptions,
                                               boolean guardFilters)
        {
            FilterElement root = doBuild(restrictions, table, options, annOptions);

            if (root.isUnsatisfiable())
                return REJECT_ALL;

            if (guardFilters && Guardrails.queryFilters.enabled(state))
                Guardrails.queryFilters.guard(root.numFilteredValues(), "Select query", false, state);

            return build(root);
        }

        private FilterElement doBuild(StatementRestrictions restrictions,
                                      TableMetadata table,
                                      QueryOptions options,
                                      ANNOptions annOptions)
        {
            FilterElement.Builder element = new FilterElement.Builder(restrictions.isDisjunction());
            this.current = element;

            for (Restrictions restrictionSet : restrictions.filterRestrictions().getRestrictions())
                restrictionSet.addToRowFilter(this, indexRegistry, options, annOptions, indexHints);

            for (ExternalRestriction expression : restrictions.filterRestrictions().getExternalExpressions())
                addAllAsConjunction(b -> expression.addToRowFilter(b, table, options));

            // Add children, optimizing out any conjunctions/disjunctions with always-true or always-false restrictions.
            // Optimizing is not needed for correctness.
            List<StatementRestrictions> children = restrictions.children();
            return restrictions.isDisjunction()
                   ? buildDisjunction(element, children, table, options, annOptions)
                   : buildConjunction(element, children, table, options, annOptions);
        }

        /**
         * Processes the children of a disjunction (OR) node, pruning always-false branches and short-circuiting
         * on any always-true branch, then returns the resulting {@link FilterElement}.
         */
        private FilterElement buildDisjunction(FilterElement.Builder disjunction,
                                               List<StatementRestrictions> children,
                                               TableMetadata table,
                                               QueryOptions options,
                                               ANNOptions annOptions)
        {
            for (StatementRestrictions child : children)
            {
                FilterElement childElement = doBuild(child, table, options, annOptions);

                // `OR FALSE` elements can be skipped in disjunctions.
                if (childElement.isUnsatisfiable())
                    continue;

                // `OR TRUE` swallows all other restrictions in disjunctions.
                if (childElement.isAlwaysSatisfied())
                    return FilterElement.REJECT_NONE;

                disjunction.children.add(childElement);
            }

            // If every OR branch was dropped the whole disjunction can never be satisfied.
            if (disjunction.expressions.isEmpty() && disjunction.children.isEmpty())
                return FilterElement.REJECT_ALL;

            return flattenOrBuild(disjunction);
        }

        /**
         * Processes the children of a conjunction (AND) node, short-circuiting on any always-false branch and
         * dropping always-true branches, then returns the resulting {@link FilterElement}.
         */
        private FilterElement buildConjunction(FilterElement.Builder conjunction,
                                               List<StatementRestrictions> children,
                                               TableMetadata table,
                                               QueryOptions options,
                                               ANNOptions annOptions)
        {
            if (CellBounds.isUnsatisfiableConjunction(conjunction.expressions, table, indexHints))
                return FilterElement.REJECT_ALL;

            for (StatementRestrictions child : children)
            {
                FilterElement childElement = doBuild(child, table, options, annOptions);

                // `AND FALSE` swallows all other restrictions in conjunctions.
                if (childElement.isUnsatisfiable())
                    return FilterElement.REJECT_ALL;

                // `AND TRUE` does nothing in conjunctions, so don't add it.
                if (!childElement.isAlwaysSatisfied())
                    conjunction.children.add(childElement);
            }

            return flattenOrBuild(conjunction);
        }

        /**
         * Flattens a single-child wrapper node (redundant disjunction/conjunction) or builds the element normally.
         */
        private static FilterElement flattenOrBuild(FilterElement.Builder element)
        {
            // A disjunction/conjunction with no expressions and exactly one child is redundant, so flatten it.
            if (element.expressions.isEmpty() && element.children.size() == 1
                && !(element.isDisjunction && requiresPartitionKeyIN(element.children.get(0))))
                return element.children.get(0);

            return element.build();
        }

        /**
         * Whether an IN on a partition key column would no longer be under OR without the disjunction that holds the
         * given element. SAI compares whole values only for those under OR (see Operation.WholeKeyExpression).
         */
        private static boolean requiresPartitionKeyIN(FilterElement element)
        {
            for (Expression expression : element.requiredExpressions())
                if (expression.operator() == Operator.IN && expression.column().isPartitionKey())
                    return true;
            return false;
        }

        /**
         * Adds multiple filter expressions to this {@link RowFilter.Builder} and joins them with AND (conjunction),
         * regardless of the current mode (conjunction / disjunction) of the {@link RowFilter.Builder}.
         * <p>
         *
         * This wrapper method makes sure we pass a {@code RowFilter.Builder} that is always in conjunction mode to the
         * respective {@code addToRowFilterDelegate} method. If multiple expressions are added to the row filter, this
         * method makes sure they are joined with AND in their own {@link FilterElement}.
         *
         * @param addToRowFilterDelegate a function that adds expressions / child filter elements
         *                               to a provided {@link RowFilter.Builder}, and expects all
         *                               added expressions to be joined with AND operator
         */
        public void addAllAsConjunction(Consumer<Builder> addToRowFilterDelegate)
        {
            if (current.isDisjunction)
            {
                // If we're in disjunction mode, we must not pass the current builder to addToRowFilter.
                // We create a new conjunction sub-builder instead and add all expressions there.
                Builder builder = new Builder(needsReconciliation, indexRegistry, indexHints, optimizerOptions)
                                  .withDocumentOptions(bm25OptionsOfDocuments, documentLimit, countsDocuments);
                addToRowFilterDelegate.accept(builder);
                hasCustomExpression |= builder.hasCustomExpression;

                if (builder.current.expressions.size() == 1 && builder.current.children.isEmpty())
                {
                    // Optimization:
                    // if there is one expression, we can just add it directly to the current FilterElement
                    // making the result tree flatter
                    current.expressions.add(builder.current.expressions.get(0));
                }
                else if (builder.current.children.size() == 1 && builder.current.expressions.isEmpty())
                {
                    // Optimization:
                    // if there is one child, we can just add it directly to the current FilterElement,
                    // making the result tree flatter, and a disjunction (such as an IN of analyzer matches) adds
                    // its expressions and children, as the equivalent OR would
                    FilterElement child = builder.current.children.get(0);
                    if (child.isDisjunction)
                    {
                        current.expressions.addAll(child.expressions);
                        current.children.addAll(child.children);
                    }
                    else
                    {
                        current.children.add(child);
                    }
                }
                else
                {
                    // More expressions means we have to create a new child node (AND) for them.
                    // Also note that we use this for adding zero expressions/children as well.
                    // A conjunction with no restrictions means selecting everything, so if we didn't add an empty
                    // AND node in such case, we could end up with a filter that misses to match some rows.
                    current.children.add(builder.current.build());
                }
            }
            else
            {
                // Just an optimisation. If we're already in the conjunction mode, we don't need to create
                // a sub-builder; we can just use this one to collect the expressions.
                addToRowFilterDelegate.accept(this);
            }
        }

        /**
         * Adds the specified simple filter expression to this builder.
         *
         * @param def the filtered column
         * @param op the filtering operator, shouldn't be {@link Operator#ANN}.
         * @param value the filtered value
         * @return the added expression
         */
        public SimpleExpression add(ColumnMetadata def, Operator op, ByteBuffer value)
        {
            assert op != Operator.ANN : "ANN expressions should be added with the addANNExpression method";
            SimpleExpression expression = new SimpleExpression(def, op, value, analyzer(def, op, value), null);
            add(expression);
            return expression;
        }

        /**
         * Adds an ordering by a scalar column to this builder.
         *
         * @param def the first ordering column
         * @param op the direction of the ordering
         * @param value the encoded null placement
         * @param tieBreakers the orderings by the next columns, see {@link Expression#tieBreakers()}
         */
        public void addOrdering(ColumnMetadata def, Operator op, ByteBuffer value, List<Expression> tieBreakers)
        {
            add(new SimpleExpression(def, op, value, analyzer(def, op, value), null, tieBreakers));
        }

        public void addMultiColumnBm25(List<ColumnMetadata> columns, float[] weights, ByteBuffer queryValue, int analyzedTermCount)
        {
            add(new MultiColumnBm25Expression(columns, weights, queryValue, analyzedTermCount));
        }

        /**
         * Adds the disjunction of the simple filter expressions of the given values to this builder.
         *
         * @param def the filtered column
         * @param op the filtering operator, shouldn't be {@link Operator#ANN}.
         * @param values the filtered values, at least one
         */
        public void addDisjunction(ColumnMetadata def, Operator op, List<ByteBuffer> values)
        {
            assert !values.isEmpty() : "A disjunction of no expressions would match every row";

            // a single value needs no disjunction
            if (values.size() == 1)
            {
                add(def, op, values.get(0));
                return;
            }

            assert op != Operator.ANN : "ANN expressions should be added with the addANNExpression method";
            FilterElement.Builder builder = new FilterElement.Builder(true);
            for (ByteBuffer value : values)
            {
                SimpleExpression expression = new SimpleExpression(def, op, value, analyzer(def, op, value), null);
                expression.validate();
                builder.expressions.add(expression);
            }
            current.children.add(builder.build());
        }

        /**
         * Adds the specified ANN expression to this builder.
         *
         * @param def the column for ANN ordering
         * @param value the value for ANN ordering
         * @param annOptions the ANN options
         */
        public void addANNExpression(ColumnMetadata def, ByteBuffer value, ANNOptions annOptions)
        {
            add(new SimpleExpression(def, Operator.ANN, value, null, annOptions));
        }

        public void addMapComparison(ColumnMetadata def, ByteBuffer key, Operator op, ByteBuffer value)
        {
            add(new MapComparisonExpression(def, key, op, value, MapComparisonExpression.usesAnalyzer(op) ? analyzer(def, op, value) : null));
        }

        @Nullable
        private Index.Analyzer analyzer(ColumnMetadata def, Operator op, ByteBuffer value)
        {
            // an IN on an analyzed index is sent as a disjunction of analyzer matches, so an IN compares raw values
            if (op == Operator.IN || op.isNullPredicate() || indexRegistry == null)
                return null;

            if (op == Operator.NEQ)
            {
                if (!def.equals(notEqualsColumn))
                {
                    notEqualsIndex = indexRegistry.getNotEqualsAnalyzerIndex(def, indexHints);
                    notEqualsColumn = def;
                }
                return notEqualsIndex.flatMap(i -> i.getAnalyzer(Operator.ANALYZER_MATCHES, value)).orElse(null);
            }

            return indexRegistry.getAnalyzerFor(def, op, value, indexHints).orElse(null);
        }

        public void addGeoDistanceExpression(ColumnMetadata def, ByteBuffer point, Operator op, ByteBuffer distance)
        {
            var primaryGeoDistanceExpression = new GeoDistanceExpression(def, point, op, distance);
            // The following logic optionally adds a second search expression in the event that the query area
            // crosses then antimeridian.
            if (primaryGeoDistanceExpression.crossesAntimeridian())
            {
                // The primry GeoDistanceExpression includes points on/over the antimeridian. Since we search
                // using the lat/lon coordinates, we must create a shifted expression that will collect
                // results on the other side of the antimeridian.
                var shiftedGeoDistanceExpression = primaryGeoDistanceExpression.buildShiftedExpression();
                if (current.isDisjunction)
                {
                    // We can add both expressions to this level of the tree because it is a disjunction.
                    add(primaryGeoDistanceExpression);
                    add(shiftedGeoDistanceExpression);
                }
                else
                {
                    // We need to add a new level to the tree so that we can get all results that match the primary
                    // or the shifted expressions.
                    var builder = new FilterElement.Builder(true);
                    primaryGeoDistanceExpression.validate();
                    shiftedGeoDistanceExpression.validate();
                    builder.expressions.add(primaryGeoDistanceExpression);
                    builder.expressions.add(shiftedGeoDistanceExpression);
                    current.children.add(builder.build());
                }
            }
            else
            {
                add(primaryGeoDistanceExpression);
            }
        }

        public void addGeoExpression(ColumnMetadata def, GeoPredicate predicate, boolean isNegated)
        {
            add(new GeoExpression(def, predicate, isNegated));
        }

        public void addCustomIndexExpression(TableMetadata metadata, IndexMetadata targetIndex, ByteBuffer value)
        {
            CustomExpression expression = CustomExpression.build(metadata, targetIndex, value);
            add(expression);
            expression.addOrdering(this);
        }

        public Builder add(Expression expression)
        {
            expression.validate();
            hasCustomExpression |= expression instanceof CustomExpression;
            current.expressions.add(expression);
            return this;
        }

        public void addUserExpression(UserExpression e)
        {
            current.expressions.add(e);
        }
    }

    /**
     * Returns some elements already read from the wrapped iterator before the ones left in it.
     */
    private static class PrependingUnfilteredRowIterator implements WrappingUnfilteredRowIterator
    {
        private final Iterator<Unfiltered> head;
        private final UnfilteredRowIterator wrapped;

        private PrependingUnfilteredRowIterator(List<Unfiltered> head, UnfilteredRowIterator wrapped)
        {
            this.head = head.iterator();
            this.wrapped = wrapped;
        }

        @Override
        public UnfilteredRowIterator wrapped()
        {
            return wrapped;
        }

        @Override
        public boolean hasNext()
        {
            return head.hasNext() || wrapped.hasNext();
        }

        @Override
        public Unfiltered next()
        {
            return head.hasNext() ? head.next() : wrapped.next();
        }
    }

    public static class FilterElement
    {
        public static final Serializer serializer = new Serializer();

        /** A filter element that filters no rows, so it is always satisfied. */
        public static final FilterElement REJECT_NONE = new FilterElement(false, Collections.emptyList(), Collections.emptyList());

        /** A filter element that filters all rows, so it can never be satisfied. */
        public static final FilterElement REJECT_ALL = new FilterElement(true, Collections.emptyList(), Collections.emptyList());

        private final boolean isDisjunction;

        private final List<Expression> expressions;

        private final List<FilterElement> children;

        public FilterElement(boolean isDisjunction, List<Expression> expressions, List<FilterElement> children)
        {
            this.isDisjunction = isDisjunction;
            this.expressions = expressions;
            this.children = children;
        }

        public boolean isDisjunction()
        {
            return isDisjunction;
        }

        private boolean containsDisjunctions()
        {
            if (isDisjunction)
                return true;

            for (FilterElement child : children)
                if (child.containsDisjunctions())
                    return true;

            return false;
        }

        private boolean hasPartitionKeyUnderDisjunction()
        {
            if (isDisjunction)
            {
                for (Expression expression : traversedExpressions())
                    if (expression.column.isPartitionKey())
                        return true;
                return false;
            }

            for (FilterElement child : children)
                if (child.hasPartitionKeyUnderDisjunction())
                    return true;

            return false;
        }

        public List<Expression> expressions()
        {
            return expressions;
        }

        @Nullable
        private String dataStaxOnlyFeature(boolean includeLike)
        {
            // nodes below DS 10 don't know about disjunctions, nor nested elements, which are not serialized for them
            if (isDisjunction || !children.isEmpty())
                return "The OR operator";

            for (Expression expression : expressions)
            {
                String feature = Expression.dataStaxOnlyFeature(expression, includeLike);
                if (feature != null)
                    return feature;
            }

            return null;
        }

        private boolean hasAnalyzer()
        {
            for (Expression expression : expressions)
            {
                if (expression.analyzer() != null)
                    return true;
            }
            for (FilterElement child : children)
            {
                if (child.hasAnalyzer())
                    return true;
            }
            return false;
        }

        private boolean requiresIndex(boolean ignoreAnalyzers)
        {
            for (Expression expression : expressions)
            {
                if (ignoreAnalyzers ? expression.hasIndexOnlyOperator() : expression.requiresIndex())
                    return true;
            }
            for (FilterElement child : children)
            {
                if (child.requiresIndex(ignoreAnalyzers))
                    return true;
            }
            return false;
        }

        @Nullable
        private CustomExpression customExpression()
        {
            for (int i = 0; i < expressions.size(); i++)
            {
                Expression expression = expressions.get(i);
                if (expression instanceof CustomExpression)
                    return (CustomExpression) expression;
            }
            for (int i = 0; i < children.size(); i++)
            {
                CustomExpression custom = children.get(i).customExpression();
                if (custom != null)
                    return custom;
            }
            return null;
        }

        private List<Expression> traversedExpressions()
        {
            List<Expression> allExpressions = new ArrayList<>(expressions);
            for (FilterElement child : children)
                allExpressions.addAll(child.traversedExpressions());
            return allExpressions;
        }

        /**
         * @return the expressions that every matching row must satisfy: those not nested under any disjunction
         */
        private List<Expression> requiredExpressions()
        {
            if (isDisjunction)
                return Collections.emptyList();

            if (children.isEmpty())
                return expressions;

            List<Expression> required = new ArrayList<>(expressions);
            for (FilterElement child : children)
                required.addAll(child.requiredExpressions());
            return required;
        }

        /**
         * @return {@code true} if the expression is evaluated against the partition key and the static row, which means
         * that it has the same result for all the rows of a partition
         */
        private static boolean isPartitionLevel(Expression expression)
        {
            return expression.column.isStatic() || expression.column.isPartitionKey();
        }

        /**
         * {@code StatementRestrictions#needsMatchingRow()} follows the same rules on the restrictions this element is
         * built from, and they must agree: the CQL layer and the row counter decide with them whether a partition with
         * no rows is returned. Custom index expressions are the exception: they need a row here, but the CQL layer doesn't
         * see them.
         *
         * @return {@code true} if a partition with no rows can't match this element
         */
        private boolean needsMatchingRow()
        {
            if (isEmpty())
                return false;

            if (isDisjunction)
            {
                // every branch must need a row
                for (Expression expression : expressions)
                    if (isPartitionLevel(expression))
                        return false;

                for (FilterElement child : children)
                    if (!child.needsMatchingRow())
                        return false;

                return true;
            }

            // any condition that needs a row is enough
            for (Expression expression : expressions)
                if (!isPartitionLevel(expression))
                    return true;

            for (FilterElement child : children)
                if (child.needsMatchingRow())
                    return true;

            return false;
        }

        private boolean hasRowLevelExpression()
        {
            for (Expression expression : expressions)
                if (!isPartitionLevel(expression))
                    return true;

            for (FilterElement child : children)
                if (child.hasRowLevelExpression())
                    return true;

            return false;
        }

        private boolean hasPartitionLevelExpression()
        {
            for (Expression expression : expressions)
                if (isPartitionLevel(expression))
                    return true;

            for (FilterElement child : children)
                if (child.hasPartitionLevelExpression())
                    return true;

            return false;
        }

        /**
         * @return {@code true} if there is a disjunction with both partition level and row level expressions below it,
         * in which case this tree can't be split in {@link #partitionLevelTree()} and {@link #rowLevelTree()}
         */
        private boolean hasDisjunctionAcrossLevels()
        {
            if (isDisjunction && hasPartitionLevelExpression() && hasRowLevelExpression())
                return true;

            for (FilterElement child : children)
                if (child.hasDisjunctionAcrossLevels())
                    return true;

            return false;
        }

        private FilterElement withoutDisjunctions()
        {
            if (isDisjunction)
                return REJECT_NONE;

            FilterElement.Builder builder = new Builder(false);
            builder.expressions.addAll(expressions);

            for (FilterElement child : children)
            {
                if (!child.isDisjunction)
                    builder.children.add(child);
            }

            return builder.build();
        }

        public FilterElement filter(Predicate<Expression> filter)
        {
            FilterElement.Builder builder = new Builder(isDisjunction);

            expressions.stream().filter(filter).forEach(builder.expressions::add);

            children.stream().map(c -> c.filter(filter)).forEach(builder.children::add);

            return builder.build();
        }

        public FilterElement filterFirstLevel(Predicate<Expression> filter)
        {
            FilterElement.Builder builder = new Builder(isDisjunction);
            expressions.stream().filter(filter).forEach(builder.expressions::add);
            builder.children.addAll(children);
            return builder.build();
        }

        public List<FilterElement> children()
        {
            return children;
        }

        public boolean isEmpty()
        {
            return expressions.isEmpty() && children.isEmpty();
        }

        /**
         * @return whether this filter element accepts any row in
         * {@link #isSatisfiedBy(TableMetadata, DecoratedKey, Row, long)}.
         */
        public boolean isAlwaysSatisfied()
        {
            return !isDisjunction && isEmpty();
        }

        /**
         * @return whether this filter element doesn't accept any row in
         * {@link #isSatisfiedBy(TableMetadata, DecoratedKey, Row, long)}.
         */
        public boolean isUnsatisfiable()
        {
            return this == REJECT_ALL;
        }

        public boolean contains(Expression expression)
        {
            return expressions.contains(expression) || children.stream().anyMatch(c -> contains(expression));
        }

        public FilterElement partitionLevelTree()
        {
            return new FilterElement(isDisjunction,
                                     expressions.stream()
                                                .filter(FilterElement::isPartitionLevel)
                                                .collect(Collectors.toList()),
                                     children.stream()
                                             .map(FilterElement::partitionLevelTree)
                                             .collect(Collectors.toList()));
        }

        public FilterElement rowLevelTree()
        {
            return new FilterElement(isDisjunction,
                                     expressions.stream()
                                                .filter(e -> !isPartitionLevel(e))
                                                .collect(Collectors.toList()),
                                     children.stream()
                                             .map(FilterElement::rowLevelTree)
                                             .collect(Collectors.toList()));
        }

        public int size()
        {
            int size = expressions.size();
            for (int i = 0; i < children.size(); i++)
                size += children.get(i).size();
            return size;
        }

        public boolean isSatisfiedBy(TableMetadata table, DecoratedKey key, Row row, long nowInSec)
        {
            if (this == REJECT_ALL)
                return false;

            if (isEmpty())
                return true;

            if (isDisjunction)
            {
                for (Expression e : expressions)
                    if (e.isSatisfiedBy(table, key, row, nowInSec))
                        return true;
                for (FilterElement child : children)
                    if (child.isSatisfiedBy(table, key, row, nowInSec))
                        return true;
                return false;
            }
            else
            {
                for (Expression e : expressions)
                    if (!e.isSatisfiedBy(table, key, row, nowInSec))
                        return false;
                for (FilterElement child : children)
                    if (!child.isSatisfiedBy(table, key, row, nowInSec))
                        return false;
                return true;
            }
        }

        /**
         * Evaluates the whole tree, reading each expression from the part of the partition that holds its column.
         *
         * @param row the row to evaluate, or {@code null} to tell if the partition matches regardless of its rows, in
         * which case row level expressions aren't satisfied
         * @param staticRow the static row of the partition
         */
        public boolean isSatisfiedBy(TableMetadata table, DecoratedKey key, @Nullable Row row, Row staticRow, long nowInSec)
        {
            if (this == REJECT_ALL)
                return false;

            if (isEmpty())
                return true;

            if (isDisjunction)
            {
                for (Expression e : expressions)
                    if (isSatisfiedBy(e, table, key, row, staticRow, nowInSec))
                        return true;
                for (FilterElement child : children)
                    if (child.isSatisfiedBy(table, key, row, staticRow, nowInSec))
                        return true;
                return false;
            }
            else
            {
                for (Expression e : expressions)
                    if (!isSatisfiedBy(e, table, key, row, staticRow, nowInSec))
                        return false;
                for (FilterElement child : children)
                    if (!child.isSatisfiedBy(table, key, row, staticRow, nowInSec))
                        return false;
                return true;
            }
        }

        private static boolean isSatisfiedBy(Expression e, TableMetadata table, DecoratedKey key, @Nullable Row row, Row staticRow, long nowInSec)
        {
            // an ordering (ANN, ORDER BY) isn't a condition on the rows
            if (e.isOrderingExpression())
                return true;

            if (isPartitionLevel(e))
                return e.isSatisfiedBy(table, key, staticRow, nowInSec);

            return row != null && e.isSatisfiedBy(table, key, row, nowInSec);
        }

        /**
         * Returns the number of values that this filter will filter out after applying any index analyzers.
         */
        public int numFilteredValues()
        {
            int result = 0;

            for (Expression expression : expressions)
                result += expression.numFilteredValues();

            for (FilterElement child : children)
                result += child.numFilteredValues();

            return result;
        }

        public String toString(boolean cql)
        {
            return toCQLString(Redaction.NONE);
        }

        public String toCQLString(Redaction redaction)
        {
            StringBuilder sb = new StringBuilder();
            for (Expression expression : expressions)
            {
                if (expression.isOrderingExpression())
                    continue;
                // a user expression may have no CQL form
                String cql = expression.toCQLString(redaction);
                if (cql.isEmpty())
                    continue;
                if (sb.length() > 0)
                    sb.append(isDisjunction ? " OR " : " AND ");
                sb.append(cql);
            }
            for (FilterElement child : children)
            {
                if (sb.length() > 0)
                    sb.append(isDisjunction ? " OR " : " AND ");
                sb.append('(');
                sb.append(child.toCQLString(redaction));
                sb.append(')');
            }
            for (Expression expression : expressions)
            {
                if (!expression.isOrderingExpression())
                    continue;
                if (sb.length() > 0)
                    sb.append(' ');
                sb.append(expression.toCQLString(redaction));
            }
            return sb.toString();
        }

        public static class Builder
        {
            private final boolean isDisjunction;
            private final List<Expression> expressions = new ArrayList<>();
            private final List<FilterElement> children = new ArrayList<>();

            public Builder(boolean isDisjunction)
            {
                this.isDisjunction = isDisjunction;
            }

            public FilterElement build()
            {
                return new FilterElement(isDisjunction, expressions, children);
            }
        }

        public static class Serializer
        {
            /**
             * Refuses to serialize disjunctions and nested elements for nodes below DS 10, which would read a
             * different filter (see {@link RowFilter#validateForPeers}). Only checked by {@link #serialize}, as for
             * expressions (see Expression.Serializer#checkSerializable).
             */
            private static void checkSerializable(FilterElement operation, int version)
            {
                boolean hasDisjunctions = operation.isDisjunction || !operation.children.isEmpty();
                if (version < MessagingService.VERSION_DS_10 && hasDisjunctions)
                    throw incompatibleVersion(version, "The OR operator");
            }

            /**
             * An ordering by several columns is sent as an expression per column, in the order of the columns.
             */
            private static List<Expression> withTieBreakers(List<Expression> expressions)
            {
                for (int i = 0; i < expressions.size(); i++)
                {
                    List<Expression> tieBreakers = expressions.get(i).tieBreakers();
                    if (tieBreakers.isEmpty())
                        continue;

                    List<Expression> all = new ArrayList<>(expressions);
                    all.addAll(i + 1, tieBreakers);
                    return all;
                }
                return expressions;
            }

            /**
             * The inverse of {@link #withTieBreakers}.
             */
            private static List<Expression> groupTieBreakers(List<Expression> expressions)
            {
                List<Expression> orderings = null;
                for (Expression expression : expressions)
                {
                    if (!expression.isOrderingExpression())
                        continue;
                    if (orderings == null)
                        orderings = new ArrayList<>(1);
                    orderings.add(expression);
                }
                if (orderings == null || orderings.size() == 1)
                    return expressions;

                Expression first = orderings.get(0);
                if (!(first instanceof SimpleExpression) || first.operator == Operator.ANN || first.operator == Operator.BM25
                    || first.operator == Operator.GEO_ORDER)
                    return expressions;
                List<Expression> tieBreakers = orderings.subList(1, orderings.size());
                List<Expression> grouped = new ArrayList<>(expressions.size());
                for (Expression expression : expressions)
                {
                    if (expression == first)
                        grouped.add(new SimpleExpression(first.column, first.operator, first.value, first.analyzer(), first.annOptions(), tieBreakers));
                    else if (!expression.isOrderingExpression())
                        grouped.add(expression);
                }
                return grouped;
            }

            public void serialize(FilterElement operation, DataOutputPlus out, int version) throws IOException
            {
                checkSerializable(operation, version);

                if (operation == FilterElement.REJECT_ALL)
                {
                    throw new AssertionError("An unsatisfiable row filter should either have produced an immediate " +
                                             "coordinator response or have been removed from the row filter.");
                }

                List<Expression> expressions = withTieBreakers(operation.expressions);
                out.writeUnsignedVInt32(expressions.size());
                for (Expression expr : expressions)
                    Expression.serializer.serialize(expr, out, version);

                if (version < MessagingService.VERSION_DS_10)
                    return;

                out.writeBoolean(operation.isDisjunction);
                out.writeUnsignedVInt32(operation.children.size());
                for (FilterElement child : operation.children)
                    serialize(child, out, version);
            }

            public FilterElement deserialize(DataInputPlus in, int version, TableMetadata metadata, IndexHints indexHints) throws IOException
            {
                int size = in.readUnsignedVInt32();
                List<Expression> expressions = new ArrayList<>(size);
                for (int i = 0; i < size; i++)
                    expressions.add(Expression.serializer.deserialize(in, version, metadata, indexHints));
                expressions = groupTieBreakers(expressions);

                if (version < MessagingService.VERSION_DS_10)
                    return new FilterElement(false, expressions, Collections.emptyList());

                boolean isDisjunction = in.readBoolean();
                size = in.readUnsignedVInt32();
                List<FilterElement> children = new ArrayList<>(size);
                for (int i  = 0; i < size; i++)
                    children.add(deserialize(in, version, metadata, indexHints));
                return new FilterElement(isDisjunction, expressions, children);
            }

            public long serializedSize(FilterElement operation, int version)
            {
                List<Expression> expressions = withTieBreakers(operation.expressions);
                long size = TypeSizes.sizeofUnsignedVInt(expressions.size());
                for (Expression expr : expressions)
                    size += Expression.serializer.serializedSize(expr, version);

                if (version < MessagingService.VERSION_DS_10)
                    return size;

                size++; // isDisjunction boolean
                size += TypeSizes.sizeofUnsignedVInt(operation.children.size());
                for (FilterElement child : operation.children)
                    size += serializedSize(child, version);
                return size;
            }
        }
    }

    /**
     * Accumulates lower and upper bounds for the expressions for a single cell to detect sets of expressions that are
     * unsatisfiable when combined into a conjunction. For example, {@code x < 0 AND x > 1} is unsatisfiable.
     * </p>
     * CQL validation forbids more than one lower bound and more than one upper bound on the same column or
     * map element in a conjunction (e.g. x > 1 AND x >= 2), so there is no need to keep the tightest bound.
     */
    @VisibleForTesting
    static class CellBounds
    {
        static final String MULTIPLE_LOWER_BOUNDS_MESSAGE = "Unexpected multiple lower bounds on the same cell";
        static final String MULTIPLE_UPPER_BOUNDS_MESSAGE = "Unexpected multiple upper bounds on the same cell";
        static final String EQUALITY_WITH_BOUNDS_MESSAGE = "Unexpected equality combined with slice bounds on the same cell";
        static final String UNEXPECTED_OPERATOR_MESSAGE = "Unexpected operator: ";

        private final AbstractType<?> type;
        private ByteBuffer lowerBound = null;
        private ByteBuffer upperBound = null;
        private boolean includesLower = true;
        private boolean includesUpper = true;
        private ByteBuffer eqValue = null; // CQL forbids multiple equalities in a conjunction
        private List<ByteBuffer> neqValues = null;

        @VisibleForTesting
        CellBounds(AbstractType<?> type)
        {
            this.type = type;
        }

        @VisibleForTesting
        void add(Operator op, ByteBuffer value)
        {
            switch (op)
            {
                case GT:
                    assert lowerBound == null : MULTIPLE_LOWER_BOUNDS_MESSAGE;
                    lowerBound = value;
                    includesLower = false;
                    break;
                case GTE:
                    assert lowerBound == null : MULTIPLE_LOWER_BOUNDS_MESSAGE;
                    lowerBound = value;
                    includesLower = true;
                    break;
                case LT:
                    assert upperBound == null : MULTIPLE_UPPER_BOUNDS_MESSAGE;
                    upperBound = value;
                    includesUpper = false;
                    break;
                case LTE:
                    assert upperBound == null : MULTIPLE_UPPER_BOUNDS_MESSAGE;
                    upperBound = value;
                    includesUpper = true;
                    break;
                case EQ:
                    eqValue = value;
                    break;
                case NEQ:
                    if (neqValues == null)
                        neqValues = new ArrayList<>();
                    neqValues.add(value);
                    break;
                default:
                    throw new AssertionError(UNEXPECTED_OPERATOR_MESSAGE + op);
            }
        }

        /**
         * Returns {@code true} if the accumulated bounds form an empty interval.
         * Handles:
         * <ul>
         *   <li>lower > upper  (e.g. {@code x > 5 AND x < 3})</li>
         *   <li>lower == upper but at least one side is strict (e.g. {@code x >= 0 AND x < 0})</li>
         *   <li>NEQ eliminates a single-point interval (e.g. {@code x >= 0 AND x <= 0 AND x != 0})</li>
         * </ul>
         */
        private boolean isUnsatisfiable()
        {
            // CQL validation forbids combining an equality with any other relation on the same column or map element
            // (e.g. x = 2 AND x > 5), so there is no need to check an equality against the slice bounds.
            assert eqValue == null || (lowerBound == null && upperBound == null) : EQUALITY_WITH_BOUNDS_MESSAGE;

            if (eqValue != null || lowerBound == null || upperBound == null)
                return false;

            int cmp = type.compareForCQL(lowerBound, upperBound);
            if (cmp > 0)
                return true;  // lower > upper

            if (cmp < 0)
                return false;

            // lower == upper
            if (!includesLower || !includesUpper)
                return true;  // e.g. x > 0 AND x < 0  or  x >= 0 AND x < 0

            // The range has been pinned to a single point (both bounds inclusive),
            // so if one of the NEQ values equals that point the interval is empty.
            if (neqValues != null)
            {
                for (ByteBuffer neq : neqValues)
                {
                    if (type.compareForCQL(neq, lowerBound) == 0)
                        return true;
                }
            }

            return false;
        }

        /**
         * Checks whether the specified conjunction of expressions forms an empty interval.
         * For example, {@code x < 1 AND x > 2} is an unsatisfiable interval.
         */
        @VisibleForTesting
        static boolean isUnsatisfiableConjunction(List<Expression> expressions, TableMetadata table, IndexHints hints)
        {
            if (expressions.size() <= 1)
                return false;

            Map<Pair<ColumnMetadata, ByteBuffer>, CellBounds> perCellBounds = new HashMap<>();

            for (Expression expression : expressions)
            {
                AbstractType<?> valueType = boundValueType(expression, table, hints);
                if (valueType == null)
                    continue;

                ByteBuffer mapKey = expression instanceof MapComparisonExpression ? ((MapComparisonExpression) expression).key : null;
                CellBounds bounds = perCellBounds.computeIfAbsent(Pair.create(expression.column, mapKey), c -> new CellBounds(valueType));
                bounds.add(expression.operator, expression.value);
            }

            for (CellBounds bounds : perCellBounds.values())
            {
                if (bounds.isUnsatisfiable())
                    return true;
            }

            return false;
        }

        /**
         * Returns the type used to compare the bounds set by the specified expression,
         * or {@code null} if the expression should not be considered when looking for empty intervals.
         */
        @Nullable
        private static AbstractType<?> boundValueType(Expression expression, TableMetadata table, IndexHints hints)
        {
            Operator op = expression.operator;
            if (!op.isSlice() && op != Operator.EQ && op != Operator.NEQ)
                return null;

            // An analyzed != can match its own value, for example if the analyzer makes no terms of it.
            if (op == Operator.NEQ && expression.analyzer() != null)
                return null;

            ColumnMetadata column = expression.column;
            AbstractType<?> valueType;

            if (expression instanceof SimpleExpression)
                valueType = column.type.unwrap();
            else if (expression instanceof MapComparisonExpression) // e.g. map['key'] > 'value'
                valueType = ((MapType<?, ?>) column.type.unwrap()).valueComparator();
            else
                return null;

            // Skip types that don't support comparison (e.g. counter columns, whose values are
            // stored in an internal representation that is not comparable as plain CQL values).
            if (valueType.comparisonType == AbstractType.ComparisonType.NOT_COMPARABLE)
                return null;

            // Skip SAI-indexed inet columns, because SAI orders inet values differently from CQL (see CNDB-12978).
            // Using the CQL order here could wrongly discard ranges that are not empty for SAI,
            // so we preserve the original behavior and let SAI deal with the empty ranges.
            if (valueType instanceof InetAddressType && isSaiIndexed(expression, table, hints))
                return null;

            return valueType;
        }

        private static boolean isSaiIndexed(Expression expression, TableMetadata table, IndexHints hints)
        {
            return !table.isVirtual() &&
                   Keyspace.openAndGetStore(table)
                           .getIndexManager()
                           .isSaiIndexed(expression, hints);
        }
    }

    public static abstract class Expression
    {
        public static final Serializer serializer = new Serializer();

        // Note: the val of this enum is used for serialization,
        // and this is why we have some UNUSEDX for values we don't use anymore
        // (we could clean those on a major protocol update, but it's not worth
        // the trouble for now)
        // VECTOR
        protected enum Kind
        {
            SIMPLE(0), MAP_COMPARISON(1), UNUSED1(2), CUSTOM(3), USER(4), VECTOR_RADIUS(100), GEO(101), MULTI_BM25(102);
            private final int val;
            Kind(int v) { val = v; }
            public int getVal() { return val; }
            public static Kind fromVal(int val)
            {
                switch (val)
                {
                    case 0: return SIMPLE;
                    case 1: return MAP_COMPARISON;
                    case 2: return UNUSED1;
                    case 3: return CUSTOM;
                    case 4: return USER;
                    case 100: return VECTOR_RADIUS;
                    case 101: return GEO;
                    case 102: return MULTI_BM25;
                    default: throw new IllegalArgumentException("Unknown index expression kind: " + val);
                }
            }
        }

        protected abstract Kind kind();

        /**
         * Returns a description of the given expression if nodes on a messaging version below
         * {@link MessagingService#VERSION_DS_10}, such as Apache Cassandra 5.0 nodes, can't deserialize it or would
         * evaluate it differently, or {@code null} if they can use it. LIKE counts only if {@code includeLike}.
         */
        @Nullable
        public static String dataStaxOnlyFeature(Expression expression, boolean includeLike)
        {
            if (expression.kind() == Kind.VECTOR_RADIUS || expression.operator() == Operator.BOUNDED_ANN)
                return "GEO_DISTANCE";

            Operator operator = expression.operator();
            if (operator == null)
                return null;

            if (expression.kind() == Kind.MAP_COMPARISON && operator != Operator.EQ)
                return String.format("The %s operator on a map entry", operator);

            if (operator.isLike())
                return includeLike ? "The LIKE operator" : null;

            if (operator == Operator.ANALYZER_MATCHES)
                return isAnalyzedEquality(expression.column()) ? null : "The : operator (and = on an analyzed index)";

            // nodes below DS 10 compare the raw values of !=
            if (operator == Operator.NEQ && expression.analyzer() != null)
                return "A != or NOT IN on an analyzed index";

            String feature = dataStax23Feature(expression);
            if (feature != null)
                return feature;

            if (!operator.isDataStaxOnly())
                return null;

            switch (operator)
            {
                case ORDER_BY_ASC:
                case ORDER_BY_DESC:
                    return "ORDER BY on a non-clustering column";
                case BM25:
                    return "ORDER BY BM25";
                default:
                    return String.format("The %s operator", operator);
            }
        }

        /**
         * Returns a description of the given expression if only nodes whose messaging version {@link
         * MessagingService#supportsDataStax23Features} can deserialize it and evaluate it, or {@code null} otherwise. Other
         * nodes would order the rows of NULLS FIRST and NULLS LAST without those that have no value, and only by the first
         * of several columns.
         */
        @Nullable
        private static String dataStax23Feature(Expression expression)
        {
            Operator operator = expression.operator();
            if (operator == null)
                return null;

            if (!expression.tieBreakers().isEmpty())
                return "ORDER BY on several columns";

            if (expression.kind() == Kind.MULTI_BM25)
                return "ORDER BY BM25 on several columns";

            if (expression.kind() == Kind.GEO)
                return (operator == Operator.NOT_GEO ? "NOT " : "") + ((GeoExpression) expression).predicate.function()
                       + (GeoText.isText(expression.column.type) ? " on a text column" : " on a geometric column");

            if (expression.kind() == Kind.MAP_COMPARISON)
            {
                // a != is the negation of a match if an analyzed index makes = one
                return operator == Operator.ANALYZER_MATCHES || (operator == Operator.NEQ && expression.analyzer() != null)
                       ? String.format("The %s operator on a map entry", operator)
                       : null;
            }

            if (operator.isNegatedPattern())
                return String.format("The NOT %s operator", operator.withoutNegation().isLike() ? "LIKE" : operator.withoutNegation());

            if (operator.isTokenPattern() || operator == Operator.REGEX || operator == Operator.FUZZY || operator.isContainsElement())
                return String.format("The %s operator", operator);

            switch (operator)
            {
                case NORMALIZED_ASC:
                case NORMALIZED_DESC:
                    return "ORDER BY NORMALIZED";
                case NORMALIZED_LT:
                case NORMALIZED_LTE:
                case NORMALIZED_GT:
                case NORMALIZED_GTE:
                    return "A range restriction on NORMALIZED";
                case IS_NULL:
                    return "IS NULL";
                case IS_NOT:
                    return "IS NOT NULL";
                case NOT_ANALYZER_MATCHES:
                    return "NOT (column : term)";
                case ORDER_BY_ASC:
                case ORDER_BY_DESC:
                    NullPlacement nulls = NullPlacement.decode(expression.value);
                    return nulls == NullPlacement.DEFAULT ? null : "ORDER BY with NULLS " + nulls;
                default:
                    return null;
            }
        }

        /**
         * Whether an analyzer match ({@code :}) on the given column is the analyzed equality that {@code =} is on
         * Apache Cassandra 5.0's analyzed indexes: every index of the column that supports it has a non-tokenizing
         * analyzer, no index_analyzer or query_analyzer, and supports {@code =}; and the column isn't a non-frozen
         * collection.
         */
        public static boolean isAnalyzedEquality(ColumnMetadata column)
        {
            TableMetadata table = Schema.instance.getTableMetadata(column.ksName, column.cfName);
            if (table == null)
                return false;

            // a match on a (non-frozen) collection is a CONTAINS, which = isn't
            if (column.type.isMultiCell())
                return false;

            boolean found = false;
            for (Index index : IndexRegistry.obtain(table).listIndexes())
            {
                if (!index.dependsOn(column) || !index.supportsExpression(column, Operator.ANALYZER_MATCHES))
                    continue;

                // The index must serve = itself, as the same analyzed equality: not with an analyzer, which Apache
                // Cassandra 5.0 doesn't have, nor with equals_behaviour_when_analyzed: unsupported.
                Map<String, String> options = index.getIndexMetadata().options;
                if (options.containsKey(LuceneAnalyzer.INDEX_ANALYZER)
                    || options.containsKey(LuceneAnalyzer.QUERY_ANALYZER)
                    || !index.supportsExpression(column, Operator.EQ))
                    return false;
                found = true;
            }
            return found;
        }

        protected final ColumnMetadata column;
        protected final Operator operator;
        protected final ByteBuffer value;

        protected Expression(ColumnMetadata column, Operator operator, ByteBuffer value)
        {
            this.column = column;
            this.operator = operator;
            this.value = value;
        }

        public boolean isCustom()
        {
            return kind() == Kind.CUSTOM;
        }

        public boolean isUserDefined()
        {
            return kind() == Kind.USER;
        }

        /** The code of this expression's kind on the wire: below 100 the kinds of Cassandra 3.0, from 100 DS-only ones. */
        public int kindCode()
        {
            return kind().getVal();
        }

        public ColumnMetadata column()
        {
            return column;
        }

        public Operator operator()
        {
            return operator;
        }

        @Nullable
        public Index.Analyzer analyzer()
        {
            return null;
        }

        /**
         * Whether only an index can evaluate this expression (see {@link Operator#requiresIndex()}). The analyzer match
         * operator can be evaluated with the analyzer this expression was given, the one of this node's index on the
         * column.
         */
        public boolean requiresIndex()
        {
            return operator.requiresIndex() && (operator.isOrderBy() || analyzer() == null);
        }

        /**
         * Whether this expression has an operator that only an index can evaluate (see {@link Operator#requiresIndex()}),
         * with or without an analyzer.
         */
        public boolean hasIndexOnlyOperator()
        {
            return operator.requiresIndex();
        }

        public boolean isOrderingExpression()
        {
            return operator != null && operator.isOrderBy();
        }

        /**
         * The orderings by the other columns of an {@code ORDER BY} on several scalar columns, if this is the ordering
         * by its first one, which is the only one that needs an index.
         */
        public List<Expression> tieBreakers()
        {
            return Collections.emptyList();
        }

        /**
         * The element of the {@code ORDER BY} clause that this scalar ordering stands for, without its tie breakers.
         */
        public String orderingToCQLString()
        {
            return String.format(operator.isNormalized() ? "NORMALIZED(%s) %s%s" : "%s %s%s",
                                 column.name.toCQLString(), operator.termOperator(), NullPlacement.decode(value).suffix());
        }

        protected boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer foundValue)
        {
            if (foundValue == null)
                return operator.selectsNulls();

            try
            {
                return isSatisfiedByNonNull(type, foundValue);
            }
            catch (InvalidPatternException e)
            {
                // a pattern that can't be compiled; the operator evaluating it doesn't know the column
                throw e.withColumn(column.name);
            }
        }

        private boolean isSatisfiedByNonNull(AbstractType<?> type, ByteBuffer foundValue)
        {
            Index.Analyzer analyzer = analyzer();

            // Note that CQL expression are always of the form 'x < 4', i.e. the tested value is on the left.
            if (analyzer == null)
                return operator.isSatisfiedBy(type, foundValue, value);

            return analyzer.isSatisfiedBy(operator, type, foundValue);
        }

        @Nullable
        public ANNOptions annOptions()
        {
            return null;
        }

        /**
         * Checks if the operator of this <code>IndexExpression</code> is a <code>CONTAINS</code> operator.
         *
         * @return <code>true</code> if the operator of this <code>IndexExpression</code> is a <code>CONTAINS</code>
         * operator, <code>false</code> otherwise.
         */
        public boolean isContains()
        {
            return Operator.CONTAINS == operator;
        }

        /**
         * Checks if the operator of this <code>IndexExpression</code> is a <code>CONTAINS_KEY</code> operator.
         *
         * @return <code>true</code> if the operator of this <code>IndexExpression</code> is a <code>CONTAINS_KEY</code>
         * operator, <code>false</code> otherwise.
         */
        public boolean isContainsKey()
        {
            return Operator.CONTAINS_KEY == operator;
        }

        /**
         * Checks the operator of this {@code IndexExpression} is any of the variations of {@code [NOT] CONTAINS [KEY]}.
         *
         * @return {@code true} if this operator is any kind of contains operator, {@code false} otherwise.
         */
        public boolean isAnyContains()
        {
            return operator.isAnyContains();
        }

        /**
         * If this expression is used to query an index, the value to use as
         * partition key for that index query.
         */
        public ByteBuffer getIndexValue()
        {
            return value;
        }

        public void validate()
        {
            checkNotNull(value, "Unsupported null value for column %s", column.name);
            checkBindValueSet(value, "Unsupported unset value for column %s", column.name);
        }

        /** @deprecated See CASSANDRA-6377 */
        @Deprecated(since = "3.5")
        public void validateForIndexing()
        {
            checkFalse(value.remaining() > FBUtilities.MAX_UNSIGNED_SHORT,
                       "Index expression values may not be larger than 64K");
        }

        /**
         * Returns whether the provided row satisfied this expression or not.
         *
         * @param metadata the metadata of the queried table
         * @param partitionKey the partition key for row to check.
         * @param row the row to check. It should *not* contain deleted cells
         * (i.e. it should come from a RowIterator).
         * @return whether the row is satisfied by this expression.
         */
        public abstract boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec);

        /**
         * Returns the number of values that this expression will check after applying any index analyzers.
         */
        protected int numFilteredValues()
        {
            return 1;
        }

        /**
         * @return the live value of the column in the row or partition key, or {@code null} if it has none
         */
        public ByteBuffer getValue(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            switch (column.kind)
            {
                case PARTITION_KEY:
                    return metadata.partitionKeyType instanceof CompositeType
                         ? CompositeType.extractComponent(partitionKey.getKey(), column.position())
                         : partitionKey.getKey();
                case CLUSTERING:
                    return row.clustering().bufferAt(column.position());
                default:
                    Cell<?> cell = row.getCell(column);
                    return cell == null || cell.isTombstone() || !cell.isLive(nowInSec) ? null : cell.buffer();
            }
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;

            if (!(o instanceof Expression))
                return false;

            Expression that = (Expression)o;

            return this.kind() == that.kind()
                && this.operator == that.operator
                && Objects.equal(this.column.name, that.column.name)
                && Objects.equal(this.value, that.value)
                && this.tieBreakers().equals(that.tieBreakers());
        }

        @Override
        public int hashCode()
        {
            return Objects.hashCode(column.name, operator, value, tieBreakers());
        }

        @Override
        public String toString()
        {
            return toCQLString(Redaction.NONE);
        }

        /**
         * Returns a CQL representation of this expression.
         *
         * @return a CQL representation of this expression
         */
        public String toCQLString(Redaction redaction)
        {
            return "";
        }

        public static class Serializer
        {
            /**
             * Refuses to serialize the DataStax-only parts of a filter (see {@link #dataStaxOnlyFeature(Expression,
             * boolean)}) for nodes below DS 10, which would fail to deserialize them or read something else, and LIKE
             * for nodes below DS 22, which may evaluate it with other semantics. The parts that need DS 23 are checked for
             * the whole filter (see RowFilter.Serializer#checkSerializable). The coordinator normally rejects such
             * queries first (see {@link RowFilter#validateForPeers}), but it may not know the version of a node yet.
             * The read then fails for that replica, right away.
             * <p>
             * This is only checked by {@link #serialize}, never by {@link #serializedSize}: a messaging connection
             * handles a failed serialization by computing the size of the message again, which must not fail too.
             */
            private static void checkSerializable(Expression expression, int version)
            {
                if (version < MessagingService.VERSION_DS_10)
                {
                    // DseReadGuard refuses the LIKE patterns that the DSE peers of a DSE mode evaluate differently
                    String feature = dataStaxOnlyFeature(expression, !DseCompat.isPre40Layout(version));
                    if (feature != null)
                        throw incompatibleVersion(version, feature);
                }
                else if (expression.operator.isLike()
                         && !MessagingService.isDataStax22OrLater(version)
                         && DatabaseDescriptor.getNewFeaturePeerVersionCheck()
                            != Config.NewFeaturePeerVersionCheck.none)
                {
                    // the coordinator rejects LIKE while the query can contact such a node (see
                    // DataStaxFeatureSupport#nodesNotSupporting), but it may not know the node's version yet, or
                    // the read may reach another datacenter
                    throw serializationRefused(version, "the LIKE operator needs DS 22");
                }
                else if (expression.kind() == Kind.MULTI_BM25 && !MessagingService.supportsDataStax23Features(version))
                {
                    throw serializationRefused(version, "ORDER BY BM25 on several columns needs DS 23");
                }
            }

            /**
             * The operator to serialize for the given expression: for nodes below DS 10, an analyzer match that is an
             * analyzed equality (see {@link #isAnalyzedEquality}) is sent as the equality those nodes evaluate the
             * same way.
             */
            private static Operator wireOperator(Expression expression, int version)
            {
                if (version < MessagingService.VERSION_DS_10
                    && expression.operator == Operator.ANALYZER_MATCHES
                    && isAnalyzedEquality(expression.column))
                    return Operator.EQ;
                return expression.operator;
            }

            public void serialize(Expression expression, DataOutputPlus out, int version) throws IOException
            {
                if (expression.kind() == Kind.CUSTOM)
                {
                    String reason = ((CustomExpression) expression).serializationError(version);
                    if (reason != null)
                        throw serializationRefused(version, reason);
                    out.writeByte(Kind.CUSTOM.getVal());
                    IndexMetadata.serializer.serialize(((CustomExpression)expression).targetIndex, out, version);
                    ByteBufferUtil.writeWithShortLength(expression.value, out);
                    return;
                }

                checkSerializable(expression, version);
                out.writeByte(expression.kind().getVal());
                if (expression.kind() == Kind.USER)
                {
                    UserExpression.serialize((UserExpression)expression, out, version);
                    return;
                }

                ByteBufferUtil.writeWithShortLength(expression.column.name.bytes, out);
                wireOperator(expression, version).writeTo(out);

                switch (expression.kind())
                {
                    case SIMPLE:
                        ByteBufferUtil.writeWithShortLength(expression.value, out);
                        if (expression.operator == Operator.ANN)
                            ANNOptions.serializer.serialize(expression.annOptions(), out, version);
                        break;
                    case MAP_COMPARISON:
                        MapComparisonExpression mexpr = (MapComparisonExpression)expression;
                        ByteBufferUtil.writeWithShortLength(mexpr.key, out);
                        ByteBufferUtil.writeWithShortLength(mexpr.value, out);
                        break;
                    case VECTOR_RADIUS:
                        GeoDistanceExpression gexpr = (GeoDistanceExpression) expression;
                        gexpr.distanceOperator.writeTo(out);
                        ByteBufferUtil.writeWithShortLength(gexpr.distance, out);
                        ByteBufferUtil.writeWithShortLength(gexpr.value, out);
                        break;
                    case GEO:
                        ByteBufferUtil.writeWithVIntLength(expression.value, out);
                        break;
                    case MULTI_BM25:
                        MultiColumnBm25Expression mbm25 = (MultiColumnBm25Expression) expression;
                        ByteBufferUtil.writeWithShortLength(mbm25.value, out);
                        out.writeUnsignedVInt32(mbm25.columns.size());
                        out.writeFloat(mbm25.weights[0]);
                        for (int i = 1; i < mbm25.columns.size(); i++)
                        {
                            ByteBufferUtil.writeWithShortLength(mbm25.columns.get(i).name.bytes, out);
                            out.writeFloat(mbm25.weights[i]);
                        }
                        break;
                }
            }

            public Expression deserialize(DataInputPlus in, int version, TableMetadata metadata, IndexHints indexHints) throws IOException
            {
                Kind kind = Kind.fromVal(in.readByte());

                // custom expressions (3.0+ only) do not contain a column or operator, only a value
                if (kind == Kind.CUSTOM)
                {
                    return CustomExpression.build(metadata,
                            IndexMetadata.serializer.deserialize(in, version, metadata),
                            ByteBufferUtil.readWithShortLength(in));
                }

                if (kind == Kind.USER)
                {
                    if (DseCompat.isDse51() && DseCompat.isPre40Layout(version))
                        throw DseCompat.refuseDse51RlacRead();
                    return UserExpression.deserialize(in, version, metadata);
                }

                ByteBuffer name = ByteBufferUtil.readWithShortLength(in);
                Operator operator = Operator.readFrom(in);
                ColumnMetadata column = metadata.getColumn(name);
                IndexRegistry indexRegistry = IndexRegistry.obtain(metadata);

                // Compact storage tables, when used with thrift, used to allow falling through this withouot throwing an
                // exception. However, since thrift was removed in 4.0, this behaviour was not restored in CASSANDRA-16217
                if (column == null)
                    throw new RuntimeException("Unknown (or dropped) column " + UTF8Type.instance.getString(name) + " during deserialization");

                switch (kind)
                {
                    case SIMPLE:
                        ByteBuffer value = ByteBufferUtil.readWithShortLength(in);
                        ANNOptions annOptions = operator == Operator.ANN ? ANNOptions.serializer.deserialize(in, version) : null;
                        // nodes below DS 10 compare the raw values of !=
                        Index.Analyzer analyzer = operator == Operator.IN || operator.isNullPredicate() || (operator == Operator.NEQ && version < MessagingService.VERSION_DS_10)
                                                  ? null
                                                  : indexRegistry.getAnalyzerFor(column, operator, value, indexHints).orElse(null);
                        return new SimpleExpression(column, operator, value, analyzer, annOptions);
                    case MAP_COMPARISON:
                        ByteBuffer key = ByteBufferUtil.readWithShortLength(in);
                        ByteBuffer val = ByteBufferUtil.readWithShortLength(in);
                        Index.Analyzer valueAnalyzer = MapComparisonExpression.usesAnalyzer(operator)
                                                       ? indexRegistry.getAnalyzerFor(column, operator, val, indexHints).orElse(null)
                                                       : null;
                        return new MapComparisonExpression(column, key, operator, val, valueAnalyzer);
                    case VECTOR_RADIUS:
                        Operator boundaryOperator = Operator.readFrom(in);
                        ByteBuffer distance = ByteBufferUtil.readWithShortLength(in);
                        ByteBuffer searchVector = ByteBufferUtil.readWithShortLength(in);
                        return new GeoDistanceExpression(column, searchVector, boundaryOperator, distance);
                    case GEO:
                        GeoExpression expression = new GeoExpression(column, GeoPredicate.deserialize(ByteBufferUtil.readWithVIntLength(in)), operator == Operator.NOT_GEO);
                        if (operator != expression.operator())
                            throw new IOException("Unexpected operator of a geo function: " + operator);
                        return expression;
                    case MULTI_BM25:
                        if (operator != Operator.BM25)
                            throw new IOException("Unexpected operator of a multi-column BM25 expression: " + operator);
                        ByteBuffer queryBytes = ByteBufferUtil.readWithShortLength(in);
                        int count = in.readUnsignedVInt32();
                        if (count < 2 || count > org.apache.cassandra.cql3.Ordering.MultiColumnBm25.MAX_COLUMNS)
                            throw new IOException("Invalid multi-column BM25 column count: " + count);
                        List<ColumnMetadata> columns = new ArrayList<>(count);
                        Set<ColumnMetadata> seen = new HashSet<>(count * 2);
                        float[] weights = new float[count];
                        columns.add(column);
                        seen.add(column);
                        weights[0] = readValidWeight(in);
                        for (int i = 1; i < count; i++)
                        {
                            ByteBuffer colName = ByteBufferUtil.readWithShortLength(in);
                            ColumnMetadata col = metadata.getColumn(colName);
                            if (col == null)
                                throw new RuntimeException("Unknown (or dropped) column " + UTF8Type.instance.getString(colName) + " during deserialization");
                            if (!seen.add(col))
                                throw new IOException("Duplicate column " + col.name + " in multi-column BM25 expression");
                            columns.add(col);
                            weights[i] = readValidWeight(in);
                        }
                        return new MultiColumnBm25Expression(columns, weights, queryBytes);
                }
                throw new AssertionError();
            }

            private static float readValidWeight(DataInputPlus in) throws IOException
            {
                float weight = in.readFloat();
                if (!(weight >= TextQuery.MIN_WEIGHT && weight <= TextQuery.MAX_WEIGHT))
                    throw new IOException("Invalid BM25 column weight: " + weight);
                return weight;
            }

            public long serializedSize(Expression expression, int version)
            {
                long size = 1; // kind byte

                // Custom expressions include neither a column or operator, but all
                // other expressions do.
                if (expression.kind() != Kind.CUSTOM && expression.kind() != Kind.USER)
                    size += ByteBufferUtil.serializedSizeWithShortLength(expression.column().name.bytes)
                            + expression.operator.serializedSize();

                switch (expression.kind())
                {
                    case SIMPLE:
                        size += ByteBufferUtil.serializedSizeWithShortLength((expression).value);
                        if (expression.operator == Operator.ANN)
                            size += ANNOptions.serializer.serializedSize(expression.annOptions(), version);
                        break;
                    case MAP_COMPARISON:
                        MapComparisonExpression mexpr = (MapComparisonExpression)expression;
                        size += ByteBufferUtil.serializedSizeWithShortLength(mexpr.key)
                              + ByteBufferUtil.serializedSizeWithShortLength(mexpr.value);
                        break;
                    case CUSTOM:
                        size += IndexMetadata.serializer.serializedSize(((CustomExpression)expression).targetIndex, version)
                               + ByteBufferUtil.serializedSizeWithShortLength(expression.value);
                        break;
                    case USER:
                        size += UserExpression.serializedSize((UserExpression)expression, version);
                        break;
                    case VECTOR_RADIUS:
                        GeoDistanceExpression geoDistanceRelation = (GeoDistanceExpression) expression;
                        size += ByteBufferUtil.serializedSizeWithShortLength(geoDistanceRelation.distance)
                                + ByteBufferUtil.serializedSizeWithShortLength(geoDistanceRelation.value)
                                + geoDistanceRelation.distanceOperator.serializedSize();
                        break;
                    case GEO:
                        size += ByteBufferUtil.serializedSizeWithVIntLength(expression.value);
                        break;
                    case MULTI_BM25:
                        MultiColumnBm25Expression mbm25 = (MultiColumnBm25Expression) expression;
                        size += ByteBufferUtil.serializedSizeWithShortLength(mbm25.value)
                                + TypeSizes.sizeofUnsignedVInt(mbm25.columns.size())
                                + (long) mbm25.columns.size() * Float.BYTES;
                        for (int i = 1; i < mbm25.columns.size(); i++)
                            size += ByteBufferUtil.serializedSizeWithShortLength(mbm25.columns.get(i).name.bytes);
                        break;
                }
                return size;
            }
        }
    }

    /**
     * An expression of the form 'column' 'op' 'value'.
     */
    public static class SimpleExpression extends Expression
    {
        @Nullable
        protected final Index.Analyzer analyzer;

        @Nullable
        private final ANNOptions annOptions;

        private final List<Expression> tieBreakers;

        public SimpleExpression(ColumnMetadata column,
                                Operator operator,
                                ByteBuffer value,
                                @Nullable Index.Analyzer analyzer,
                                @Nullable ANNOptions annOptions)
        {
            this(column, operator, value, analyzer, annOptions, Collections.emptyList());
        }

        private SimpleExpression(ColumnMetadata column,
                                 Operator operator,
                                 ByteBuffer value,
                                 @Nullable Index.Analyzer analyzer,
                                 @Nullable ANNOptions annOptions,
                                 List<Expression> tieBreakers)
        {
            super(column, operator, value);
            this.analyzer = analyzer;
            this.annOptions = annOptions;
            this.tieBreakers = tieBreakers;
        }

        @Override
        public List<Expression> tieBreakers()
        {
            return tieBreakers;
        }

        @Override
        @Nullable
        public Index.Analyzer analyzer()
        {
            return analyzer;
        }

        @Override
        public int numFilteredValues()
        {
            return analyzer == null
                    ? super.numFilteredValues()
                    : analyzer.queriedTokens().size();
        }

        @Nullable
        public ANNOptions annOptions()
        {
            return annOptions;
        }

        @Override
        public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            assert value != null;
            if (operator.isNullPredicate())
                return hasLiveValue(row, column, nowInSec) == (operator == Operator.IS_NOT);

            switch (operator)
            {
                case EQ:
                case NEQ:
                case IN:
                case NOT_IN:
                case LT:
                case LTE:
                case GTE:
                case GT:
                    {
                        assert !column.isComplex() : "Only CONTAINS and CONTAINS_KEY are supported for collection types";

                        ByteBuffer foundValue = getValue(metadata, partitionKey, row, nowInSec);

                        if (foundValue == null)
                            return false;

                        // In order to support operators on Counter types, their value has to be extracted from internal
                        // representation. See CASSANDRA-11629
                        if (column.type.isCounter())
                        {
                            ByteBuffer counterValue = LongType.instance.decompose(CounterContext.instance().total(foundValue, ByteBufferAccessor.instance));
                            return isSatisfiedBy(LongType.instance, counterValue);
                        }
                        else
                        {
                            return isSatisfiedBy(column.type, foundValue);
                        }
                    }
                case TOKEN_LIKE:
                case TOKEN_REGEX:
                case TOKEN_FUZZY:
                case NORMALIZED_LT:
                case NORMALIZED_LTE:
                case NORMALIZED_GT:
                case NORMALIZED_GTE:
                case LIKE_PREFIX:
                case LIKE_SUFFIX:
                case LIKE_CONTAINS:
                case LIKE_MATCHES:
                case REGEX:
                case FUZZY:
                case NOT_TOKEN_LIKE:
                case NOT_TOKEN_REGEX:
                case NOT_TOKEN_FUZZY:
                case NOT_LIKE_PREFIX:
                case NOT_LIKE_SUFFIX:
                case NOT_LIKE_CONTAINS:
                case NOT_LIKE_MATCHES:
                case NOT_REGEX:
                case NOT_FUZZY:
                case ANALYZER_MATCHES:
                case NOT_ANALYZER_MATCHES:
                case ANN:
                case BM25:
                    {
                        assert !column.isComplex() : "Only CONTAINS and CONTAINS_KEY are supported for collection types";
                        ByteBuffer foundValue = getValue(metadata, partitionKey, row, nowInSec);
                        // Note that CQL expression are always of the form 'x < 4', i.e. the tested value is on the left.
                        return isSatisfiedBy(column.type, foundValue);
                    }
                case CONTAINS:
                    return contains(metadata, partitionKey, row, nowInSec);
                case CONTAINS_KEY:
                    return containsKey(metadata, partitionKey, row, nowInSec);
                case NOT_CONTAINS:
                    return !contains(metadata, partitionKey, row, nowInSec);
                case NOT_CONTAINS_KEY:
                    return !containsKey(metadata, partitionKey, row, nowInSec);
                case CONTAINS_LIKE:
                case CONTAINS_KEY_LIKE:
                case CONTAINS_LT:
                case CONTAINS_LTE:
                case CONTAINS_GT:
                case CONTAINS_GTE:
                case CONTAINS_KEY_LT:
                case CONTAINS_KEY_LTE:
                case CONTAINS_KEY_GT:
                case CONTAINS_KEY_GTE:
                    return containsElement(metadata, partitionKey, row, nowInSec);
            }
            throw new AssertionError("Unsupported operator: " + operator);
        }

        public static boolean hasLiveValue(Row row, ColumnMetadata column, long nowInSec)
        {
            if (row == null || row.isStatic() != column.isStatic())
                return false;
            if (!column.isComplex())
            {
                Cell<?> cell = row.getCell(column);
                return cell != null && cell.isLive(nowInSec);
            }
            ComplexColumnData data = row.getComplexColumnData(column);
            if (data != null)
                for (Cell<?> cell : data)
                    if (cell.isLive(nowInSec))
                        return true;
            return false;
        }

        private boolean contains(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            assert column.type.unwrap().isCollection();

            CollectionType<?> type = (CollectionType<?>) column.type.unwrap();

            if (column.isComplex())
            {
                ComplexColumnData complexData = row.getComplexColumnData(column);
                if (complexData != null)
                {
                    AbstractType<?> elementType = type.kind == CollectionType.Kind.SET ? type.nameComparator() : type.valueComparator();
                    for (Cell<?> cell : complexData)
                    {
                        // the row isn't purged when the read needs reconciliation (see RowFilter#filter)
                        if (!cell.isLive(nowInSec))
                            continue;

                        ByteBuffer elementValue = type.kind == CollectionType.Kind.SET ? cell.path().get(0) : cell.buffer();
                        if (analyzer != null)
                        {
                            List<ByteBuffer> elementTokens = analyzer.indexedTokens(elementValue);
                            List<ByteBuffer> queriedTokens = analyzer.queriedTokens();
                            // A value the analyzer makes no terms of (such as '' for a tokenizing analyzer) is held by
                            // no element, as the index finds no term for it, rather than by all of them
                            if (queriedTokens.isEmpty())
                                return false;
                            if (Operator.ANALYZER_MATCHES.isSatisfiedByAnalyzed(elementType, elementTokens, queriedTokens))
                                return true;
                        }
                        else
                        {
                            if (Operator.EQ.isSatisfiedBy(elementType, elementValue, value))
                                return true;
                        }
                    }
                }
                return false;
            }
            else
            {
                assert analyzer == null : "Analyzers are not supported on frozen collections";
                ByteBuffer foundValue = getValue(metadata, partitionKey, row, nowInSec);
                return foundValue != null && Operator.CONTAINS.isSatisfiedBy(type, foundValue, value);
            }
        }

        private boolean containsElement(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            CollectionType<?> type = (CollectionType<?>) column.type.unwrap();
            if (!column.isComplex())
                return isSatisfiedBy(type, getValue(metadata, partitionKey, row, nowInSec));

            ComplexColumnData complexData = row.getComplexColumnData(column);
            if (complexData == null)
                return false;

            boolean isInPath = operator.isContainsKeyElement() || type.kind == CollectionType.Kind.SET;
            AbstractType<?> elementType = isInPath ? type.nameComparator() : type.valueComparator();
            for (Cell<?> cell : complexData)
            {
                if (cell.isLive(nowInSec)
                    && operator.elementOperator().isSatisfiedBy(elementType, isInPath ? cell.path().get(0) : cell.buffer(), value))
                    return true;
            }
            return false;
        }

        private boolean containsKey(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            assert column.type.unwrap() instanceof MapType;
            MapType<?, ?> mapType = (MapType<?, ?>) column.type.unwrap();
            if (column.isComplex())
            {
                if (analyzer != null)
                {
                    // A row without the map has no keys
                    ComplexColumnData complexData = row.getComplexColumnData(column);
                    if (complexData == null)
                        return false;
                    for (Cell<?> cell : complexData)
                    {
                        if (!cell.isLive(nowInSec))
                            continue;

                        AbstractType<?> elementType = mapType.nameComparator();
                        ByteBuffer elementValue = cell.path().get(0);
                        List<ByteBuffer> elementTokens = analyzer.indexedTokens(elementValue);
                        List<ByteBuffer> queriedTokens = analyzer.queriedTokens();
                        // As in contains(): a value of no terms is no key's
                        if (queriedTokens.isEmpty())
                            return false;
                        if (Operator.ANALYZER_MATCHES.isSatisfiedByAnalyzed(elementType, elementTokens, queriedTokens))
                            return true;
                    }
                    return false;
                }
                Cell<?> cell = row.getCell(column, CellPath.create(value));
                return cell != null && cell.isLive(nowInSec);
            }
            else
            {
                assert analyzer == null : "Analyzers are not supported on frozen collections";
                ByteBuffer foundValue = getValue(metadata, partitionKey, row, nowInSec);
                return foundValue != null && Operator.CONTAINS_KEY.isSatisfiedBy(mapType, foundValue, value);
            }
        }

        @Override
        public String toCQLString(Redaction redaction)
        {
            if (operator.isNegatedPattern())
                return String.format("NOT (%s)", new SimpleExpression(column, operator.withoutNegation(), value, analyzer, annOptions).toCQLString(redaction));

            AbstractType<?> type = column.type;
            switch (operator)
            {
                case CONTAINS:
                case NOT_CONTAINS:
                    assert type.unwrap() instanceof CollectionType;
                    CollectionType<?> ct = (CollectionType<?>)type.unwrap();
                    type = ct.kind == CollectionType.Kind.SET ? ct.nameComparator() : ct.valueComparator();
                    break;
                case CONTAINS_KEY:
                case NOT_CONTAINS_KEY:
                    assert type.unwrap() instanceof MapType;
                    type = ((MapType<?, ?>)type.unwrap()).nameComparator();
                    break;
                case CONTAINS_LIKE:
                case CONTAINS_KEY_LIKE:
                case CONTAINS_LT:
                case CONTAINS_LTE:
                case CONTAINS_GT:
                case CONTAINS_GTE:
                case CONTAINS_KEY_LT:
                case CONTAINS_KEY_LTE:
                case CONTAINS_KEY_GT:
                case CONTAINS_KEY_GTE:
                    CollectionType<?> collection = (CollectionType<?>) type.unwrap();
                    type = operator.isContainsKeyElement() || collection.kind == CollectionType.Kind.SET
                           ? collection.nameComparator()
                           : collection.valueComparator();
                    if (operator.elementOperator().isLike())
                        return likeToCQLString("'%s'", type, redaction, false);
                    break;
                case IN:
                case NOT_IN:
                    String list = ListType.getInstance(type.freeze(), false).toCQLString(value, redaction);
                    if (!redaction.shouldRedact())
                        list = '(' + list.substring(1, list.length() - 1) + ')';
                    return String.format("%s %s %s", column.name.toCQLString(), operator, truncateValue(list));
                case NORMALIZED_ASC:
                case NORMALIZED_DESC:
                case ORDER_BY_ASC:
                case ORDER_BY_DESC:
                    // These don't have a value, so we return here to prevent an error calling type.getString(value)
                    StringBuilder ordering = new StringBuilder("ORDER BY ").append(orderingToCQLString());
                    for (Expression tieBreaker : tieBreakers)
                        ordering.append(", ").append(tieBreaker.orderingToCQLString());
                    return ordering.toString();
                case NORMALIZED_LT:
                case NORMALIZED_LTE:
                case NORMALIZED_GT:
                case NORMALIZED_GTE:
                    return String.format("NORMALIZED(%s) %s %s", column.name.toCQLString(), operator.termOperator(),
                                         truncateValue(type.toCQLString(value, redaction)));
                case IS_NULL:
                case IS_NOT:
                    return column.name.toCQLString() + ' ' + operator + " NULL";
                case NOT_ANALYZER_MATCHES:
                    return String.format("NOT (%s : %s)", column.name.toCQLString(), truncateValue(type.toCQLString(value, redaction)));
                case ANN:
                    return String.format("ORDER BY %s ANN OF %s", column.name.toCQLString(), truncateValue(type.toCQLString(value, redaction)));
                case BM25:
                    return String.format("ORDER BY %s BM25 OF %s", column.name.toCQLString(), truncateValue(type.toCQLString(value, redaction)));
                case FUZZY:
                case TOKEN_FUZZY:
                    if (redaction.shouldRedact())
                        return String.format("%s %s ?", column.name.toCQLString(), operator);
                    return String.format("%s %s %s~%d", column.name.toCQLString(), operator,
                                         truncateValue(type.toCQLString(LikePatterns.fuzzyTerm(value), redaction)),
                                         LikePatterns.maxEdits(value));
                case LIKE_PREFIX:
                    return likeToCQLString("'%s%%'", type, redaction, true);
                case LIKE_SUFFIX:
                    return likeToCQLString("'%%%s'", type, redaction, true);
                case LIKE_CONTAINS:
                    return likeToCQLString("'%%%s%%'", type, redaction, true);
                case TOKEN_LIKE:
                case LIKE_MATCHES:
                    // already a pattern, in the internal form of LikePatterns#ESCAPE
                    return likeToCQLString("'%s'", type, redaction, false);
                default:
                    break;
            }
            return String.format("%s %s %s", column.name.toCQLString(), operator, truncateValue(type.toCQLString(value, redaction)));
        }

        private String likeToCQLString(String pattern, AbstractType<?> type, Redaction redaction, boolean literal)
        {
            String op = operator == Operator.TOKEN_LIKE || operator.isContainsElement() ? operator.toString() : "LIKE";
            if (redaction.shouldRedact())
                return String.format("%s %s ?", column.name.toCQLString(), op);

            String term = type.getString(value);
            if (literal)
                term = LikePatterns.escape(term);
            String stringValue = String.format(pattern, term.replace("'", "''"));
            String escape = term.indexOf(LikePatterns.ESCAPE) >= 0 ? " ESCAPE '" + LikePatterns.ESCAPE + '\'' : "";
            return String.format("%s %s %s%s", column.name.toCQLString(), op, truncateValue(stringValue), escape);
        }

        private static String truncateValue(String value)
        {
            return value.length() > 9 ? value.substring(0, 6) + "..." : value;
        }

        @Override
        protected Kind kind()
        {
            return Kind.SIMPLE;
        }
    }

    /**
     * An expression of the form 'column' ['key'] OPERATOR 'value' (which is only
     * supported when 'column' is a map) and where the operator can be {@link Operator#EQ}, {@link Operator#NEQ},
     * {@link Operator#LT}, {@link Operator#LTE}, {@link Operator#GT}, {@link Operator#GTE} or
     * {@link Operator#ANALYZER_MATCHES}.
     */
    public static class MapComparisonExpression extends Expression
    {
        private final ByteBuffer key;
        /** The analyzer of the map values, for the operators that {@link #usesAnalyzer}. */
        @Nullable
        private final Index.Analyzer analyzer;
        private ByteBuffer indexValue = null;

        public MapComparisonExpression(ColumnMetadata column,
                                       ByteBuffer key,
                                       Operator operator,
                                       ByteBuffer value)
        {
            this(column, key, operator, value, null);
        }

        public MapComparisonExpression(ColumnMetadata column,
                                       ByteBuffer key,
                                       Operator operator,
                                       ByteBuffer value,
                                       @Nullable Index.Analyzer analyzer)
        {
            super(column, operator, value);
            assert column.type instanceof MapType
                   && (operator == Operator.EQ || operator == Operator.NEQ || operator.isSlice() || operator == Operator.ANALYZER_MATCHES);
            this.key = key;
            this.analyzer = analyzer;
        }

        /**
         * Whether an analyzed index of the map entries serves the operator, or, for a !=, the = that it negates. An =
         * that such an index serves is an analyzer match.
         */
        private static boolean usesAnalyzer(Operator operator)
        {
            return operator == Operator.ANALYZER_MATCHES || operator == Operator.NEQ;
        }

        @Override
        @Nullable
        public Index.Analyzer analyzer()
        {
            return analyzer;
        }

        @Override
        protected int numFilteredValues()
        {
            return analyzer == null ? super.numFilteredValues() : analyzer.queriedTokens().size();
        }

        @Override
        public void validate() throws InvalidRequestException
        {
            checkNotNull(key, "Unsupported null map key for column %s", column.name);
            checkBindValueSet(key, "Unsupported unset map key for column %s", column.name);
            checkNotNull(value, "Unsupported null map value for column %s", column.name);
            checkBindValueSet(value, "Unsupported unset map value for column %s", column.name);
        }

        /**
         * @return the map key this expression compares the value of
         */
        public ByteBuffer getMapKey()
        {
            return key;
        }

        /**
         * @return the value the map value at {@link #getMapKey()} is compared to
         */
        public ByteBuffer getMapValue()
        {
            return value;
        }

        @Override
        public ByteBuffer getIndexValue()
        {
            if (indexValue == null)
                indexValue = CompositeType.build(ByteBufferAccessor.instance, key, value);
            return indexValue;
        }

        /**
         * Returns whether the provided row satisfies this expression. For equality, it validates that the row contains
         * the exact key/value pair, or, with an analyzer, that the value of the key has all the terms of the queried one.
         * For inequalities, it validates that the row contains the key, then that the value satisfies the inequality.
         *
         * @param metadata the metadata of the queried table
         * @param partitionKey the partition key for row to check.
         * @param row the row to check. It should *not* contain deleted cells
         * @param nowInSec the current time in seconds (to know what is live and what isn't).
         * (i.e. it should come from a RowIterator).
         * @return whether the row is satisfied by this expression.
         */
        @Override
        public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            return isSatisfiedByEq(metadata, partitionKey, row, nowInSec) ^ (operator == Operator.NEQ);
        }

        private boolean isSatisfiedByEq(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            assert key != null;
            // We support null conditions for LWT (in ColumnCondition) but not for RowFilter.
            // TODO: we should try to merge both code someday.
            assert value != null;

            if (row.isStatic() != column.isStatic())
                return true;

            int comp;
            MapType<?, ?> mt = (MapType<?, ?>)column.type;
            if (column.isComplex())
            {
                Cell<?> cell = row.getCell(column, CellPath.create(key));
                if (cell == null || !cell.isLive(nowInSec))
                    return false;
                if (analyzer != null)
                    return Operator.ANALYZER_MATCHES.isSatisfiedByAnalyzed(mt.valueComparator(),
                                                                           analyzer.indexedTokens(cell.buffer()),
                                                                           analyzer.queriedTokens());
                comp = mt.valueComparator().compare(cell.buffer(), value);
            }
            else
            {
                ByteBuffer serializedMap = getValue(metadata, partitionKey, row, nowInSec);
                if (serializedMap == null)
                    return false;

                ByteBuffer foundValue = mt.getSerializer().getSerializedValue(serializedMap, key, mt.getKeysType());
                if (foundValue == null)
                    return false;
                comp = mt.valueComparator().compare(foundValue, value);
            }
            switch (operator) {
                case EQ:
                case NEQ: // NEQ is inverted in calling method. We do this to simplify handling of null cells.
                    return comp == 0;
                case LT:
                    return comp < 0;
                case LTE:
                    return comp <= 0;
                case GT:
                    return comp > 0;
                case GTE:
                    return comp >= 0;
                default:
                    throw new AssertionError("Unsupported operator: " + operator);
            }
        }

        @Override
        public String toCQLString(Redaction redaction)
        {
            MapType<?, ?> mt = (MapType<?, ?>) column.type;
            return String.format("%s[%s] %s %s",
                                 column.name.toCQLString(),
                                 mt.nameComparator().toCQLString(key, redaction),
                                 operator,
                                 mt.valueComparator().toCQLString(value, redaction));
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;

            if (!(o instanceof MapComparisonExpression))
                return false;

            MapComparisonExpression that = (MapComparisonExpression)o;

            return Objects.equal(this.column.name, that.column.name)
                && this.operator == that.operator
                && Objects.equal(this.key, that.key)
                && Objects.equal(this.value, that.value);
        }

        @Override
        public int hashCode()
        {
            return Objects.hashCode(column.name, operator, key, value);
        }

        @Override
        protected Kind kind()
        {
            return Kind.MAP_COMPARISON;
        }

        /**
         * Get the lower bound for this expression. When the expression is EQ, GT, or GTE, the lower bound is the
         * expression itself. When the expression is LT or LTE, the lower bound is the map's key becuase
         * {@link ByteBuffer} comparisons will work correctly.
         * @return the lower bound for this expression.
         */
        public ByteBuffer getLowerBound()
        {
            switch (operator) {
                case EQ:
                case GT:
                case GTE:
                    return this.getIndexValue();
                case LT:
                case LTE:
                    return CompositeType.extractFirstComponentAsTrieSearchPrefix(getIndexValue(), true);
                default:
                    throw new AssertionError("Unsupported operator: " + operator);
            }
        }

        /**
         * Get the upper bound for this expression. When the expression is EQ, LT, or LTE, the upper bound is the
         * expression itself. When the expression is GT or GTE, the upper bound is the map's key with the last byte
         * set to 1 so that {@link ByteBuffer} comparisons will work correctly.
         * @return the upper bound for this express
         */
        public ByteBuffer getUpperBound()
        {
            switch (operator) {
                case GT:
                case GTE:
                    return CompositeType.extractFirstComponentAsTrieSearchPrefix(getIndexValue(), false);
                case EQ:
                case LT:
                case LTE:
                    return this.getIndexValue();
                default:
                    throw new AssertionError("Unsupported operator: " + operator);
            }
        }
    }

    public static class GeoDistanceExpression extends Expression
    {
        private final ByteBuffer distance;
        private final Operator distanceOperator;
        private final float searchRadiusMeters;
        private final float searchLat;
        private final float searchLon;
        // Whether this is a shifted expression, which is used to handle crossing the antimeridian
        private final boolean isShifted;

        public GeoDistanceExpression(ColumnMetadata column, ByteBuffer point, Operator operator, ByteBuffer distance)
        {
            this(column, point, operator, distance, false);
        }

        private GeoDistanceExpression(ColumnMetadata column, ByteBuffer point, Operator operator, ByteBuffer distance, boolean isShifted)
        {
            super(column, Operator.BOUNDED_ANN, point);
            assert column.type instanceof VectorType && (operator == Operator.LTE || operator == Operator.LT);
            this.isShifted = isShifted;
            this.distanceOperator = operator;
            this.distance = distance;
            searchRadiusMeters = FloatType.instance.compose(distance);
            float[] pointVector = TypeUtil.decomposeVector(column.type, point);
            // This is validated earlier in the parser because the column requires size 2, so only assert on it
            assert pointVector.length == 2 : "GEO_DISTANCE requires search vector to have 2 dimensions.";
            searchLat = pointVector[0];
            searchLon = pointVector[1];
        }

        public boolean crossesAntimeridian()
        {
            return GeoUtil.crossesAntimeridian(searchLat, searchLon, searchRadiusMeters);
        }

        /**
         * @return a new {@link GeoDistanceExpression} that is shifted by 360 degrees and can correctly search
         * on the opposite side of the antimeridian.
         */
        public GeoDistanceExpression buildShiftedExpression()
        {
            float shiftedLon = searchLon > 0 ? searchLon - 360 : searchLon + 360;
            var newPoint = VectorType.getInstance(FloatType.instance, 2)
                                     .decompose(List.of(searchLat, shiftedLon));
            return new GeoDistanceExpression(column, newPoint, distanceOperator, distance, true);
        }

        public Operator getDistanceOperator()
        {
            return distanceOperator;
        }

        public ByteBuffer getDistance()
        {
            return distance;
        }

        @Override
        public void validate() throws InvalidRequestException
        {
            checkBindValueSet(distance, "Unsupported unset distance for column %s", column.name);
            checkBindValueSet(value, "Unsupported unset vector value for column %s", column.name);

            if (searchRadiusMeters <= 0)
                throw new InvalidRequestException("GEO_DISTANCE radius must be positive, got " + searchRadiusMeters);

            if (searchLat < -90 || searchLat > 90)
                throw new InvalidRequestException("GEO_DISTANCE latitude must be between -90 and 90 degrees, got " + searchLat);
            if (!isShifted && (searchLon < -180 || searchLon > 180))
                throw new InvalidRequestException("GEO_DISTANCE longitude must be between -180 and 180 degrees, got " + searchLon);
        }

        @Override
        public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            ByteBuffer foundValue = getValue(metadata, partitionKey, row, nowInSec);
            if (foundValue == null)
                return false;
            float[] foundVector = TypeUtil.decomposeVector(column.type, foundValue);
            double haversineDistance = SloppyMath.haversinMeters(foundVector[0], foundVector[1], searchLat, searchLon);
            switch (distanceOperator)
            {
                case LTE:
                    return haversineDistance <= searchRadiusMeters;
                case LT:
                    return haversineDistance < searchRadiusMeters;
                default:
                    throw new AssertionError("Unsupported operator: " + operator);
            }
        }

        @Override
        public String toCQLString(Redaction redaction)
        {
            return String.format("GEO_DISTANCE(%s, %s) %s %s",
                                 column.name.toCQLString(),
                                 column.type.toCQLString(value, redaction),
                                 distanceOperator,
                                 FloatType.instance.toCQLString(distance, redaction));
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;

            if (!(o instanceof GeoDistanceExpression))
                return false;

            GeoDistanceExpression that = (GeoDistanceExpression)o;

            return Objects.equal(this.column.name, that.column.name)
                   && this.distanceOperator == that.distanceOperator
                   && Objects.equal(this.distance, that.distance)
                   && Objects.equal(this.value, that.value);
        }

        @Override
        public int hashCode()
        {
            return Objects.hashCode(column.name, distanceOperator, value, distance);
        }

        @Override
        protected Kind kind()
        {
            return Kind.VECTOR_RADIUS;
        }
    }

    /**
     * A function of the place in a geometric column, such as GEO_WITHIN, or the distance the rows are ordered by.
     */
    public static final class GeoExpression extends Expression
    {
        private final GeoPredicate predicate;

        private GeoExpression(ColumnMetadata column, GeoPredicate predicate, boolean isNegated)
        {
            super(column, predicate.order() != null ? Operator.GEO_ORDER : isNegated ? Operator.NOT_GEO : Operator.GEO, predicate.serialized());
            this.predicate = predicate;
        }

        public GeoPredicate predicate()
        {
            return predicate;
        }

        @Override
        public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            ByteBuffer foundValue = getValue(metadata, partitionKey, row, nowInSec);
            boolean matches = foundValue != null && foundValue.hasRemaining() && predicate.matches(column.type, foundValue);
            return matches != (operator == Operator.NOT_GEO);
        }

        @Override
        public String toCQLString(Redaction redaction)
        {
            String condition = predicate.toCQLString(column.name, redaction);
            return operator == Operator.NOT_GEO ? "NOT (" + condition + ')' : condition;
        }

        @Override
        protected Kind kind()
        {
            return Kind.GEO;
        }
    }

    /**
     * Multi-column weighted BM25 ordering expression for {@code ORDER BY (col1 ^ w1, col2 ^ w2, ...) BM25 OF query}.
     */
    public static final class MultiColumnBm25Expression extends Expression
    {
        private final List<ColumnMetadata> columns;
        private final float[] weights;
        private final int analyzedTermCount;

        public MultiColumnBm25Expression(List<ColumnMetadata> columns, float[] weights, ByteBuffer queryValue)
        {
            this(columns, weights, queryValue, 1);
        }

        public MultiColumnBm25Expression(List<ColumnMetadata> columns, float[] weights, ByteBuffer queryValue, int analyzedTermCount)
        {
            super(columns.get(0), Operator.BM25, queryValue);
            assert columns.size() >= 2 && columns.size() == weights.length;
            this.columns = Collections.unmodifiableList(new ArrayList<>(columns));
            this.weights = weights.clone();
            this.analyzedTermCount = Math.max(1, analyzedTermCount);
        }

        public List<ColumnMetadata> columns()
        {
            return columns;
        }

        public float[] weights()
        {
            return weights.clone();
        }

        @Override
        public int numFilteredValues()
        {
            return analyzedTermCount;
        }

        @Override
        public void validate()
        {
            super.validate();
            if (value.remaining() > FBUtilities.MAX_UNSIGNED_SHORT)
                throw new InvalidRequestException(String.format(StorageAttachedIndex.QUERY_VALUE_TOO_LARGE_ERROR_MESSAGE,
                                                                "Query value",
                                                                column.name,
                                                                value.remaining(),
                                                                FBUtilities.MAX_UNSIGNED_SHORT));
            for (int i = 0; i < columns.size(); i++)
            {
                if (!(weights[i] >= TextQuery.MIN_WEIGHT && weights[i] <= TextQuery.MAX_WEIGHT))
                    throw new InvalidRequestException(String.format("BM25 column weight for %s must be between %s and %s, got %s",
                                                                    columns.get(i).name, TextQuery.MIN_WEIGHT, TextQuery.MAX_WEIGHT, weights[i]));
            }
        }

        @Override
        public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            for (int i = 0; i < columns.size(); i++)
            {
                if (SimpleExpression.hasLiveValue(row, columns.get(i), nowInSec))
                    return true;
            }
            return false;
        }

        @Override
        public String toCQLString(Redaction redaction)
        {
            StringBuilder sb = new StringBuilder("ORDER BY (");
            for (int i = 0; i < columns.size(); i++)
            {
                if (i > 0)
                    sb.append(", ");
                sb.append(columns.get(i).name.toCQLString());
                if (weights[i] != 1.0f)
                    sb.append(" ^ ").append(weights[i]);
            }
            sb.append(") BM25 OF ").append(SimpleExpression.truncateValue(UTF8Type.instance.toCQLString(value, redaction)));
            return sb.toString();
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof MultiColumnBm25Expression))
                return false;
            MultiColumnBm25Expression that = (MultiColumnBm25Expression) o;
            return super.equals(o) && columns.equals(that.columns) && Arrays.equals(weights, that.weights);
        }

        @Override
        public int hashCode()
        {
            int result = super.hashCode();
            result = 31 * result + columns.hashCode();
            result = 31 * result + Arrays.hashCode(weights);
            return result;
        }

        @Override
        protected Kind kind()
        {
            return Kind.MULTI_BM25;
        }
    }

    /**
     * A custom index expression for use with 2i implementations which support custom syntax and which are not
     * necessarily linked to a single column in the base table.
     */
    public static class CustomExpression extends Expression
    {
        private final IndexMetadata targetIndex;
        private final TableMetadata table;

        public CustomExpression(TableMetadata table, IndexMetadata targetIndex, ByteBuffer value)
        {
            // The operator is not relevant, but Expression requires it so for now we just hardcode EQ
            super(makeDefinition(table, targetIndex), Operator.EQ, value);
            this.targetIndex = targetIndex;
            this.table = table;
        }

        public static CustomExpression build(TableMetadata metadata, IndexMetadata targetIndex, ByteBuffer value)
        {
            // delegate the expression creation to the target custom index, which a replica may not have yet
            Index index = Keyspace.openAndGetStore(metadata).indexManager.getIndex(targetIndex);
            return index == null ? new UnavailableExpression(metadata, targetIndex, value) : index.customExpressionFor(metadata, value);
        }

        private static ColumnMetadata makeDefinition(TableMetadata table, IndexMetadata index)
        {
            // Similarly to how we handle non-defined columns in thift, we create a fake column definition to
            // represent the target index. This is definitely something that can be improved though.
            return ColumnMetadata.regularColumn(table, ByteBuffer.wrap(index.name.getBytes()), BytesType.instance);
        }

        public IndexMetadata getTargetIndex()
        {
            return targetIndex;
        }

        public ByteBuffer getValue()
        {
            return value;
        }

        protected void validateForPeers(String keyspace, ConsistencyLevel consistency)
        {
        }

        @Nullable
        protected String serializationError(int version)
        {
            return null;
        }

        /**
         * @return whether the result depends on the values of a column, unless its index depends on it for every expression
         */
        public boolean restricts(ColumnMetadata column)
        {
            return false;
        }

        /**
         * Adds the order by the similarity to a vector that the value of this expression has, if it has one.
         */
        protected void addOrdering(Builder filter)
        {
        }

        /**
         * @return whether it gives the order of the rows, which only its index knows
         */
        public boolean isOrdered()
        {
            return false;
        }

        /**
         * @return whether the order of the rows that it gives depends on the values of the column
         */
        public boolean isOrderedBy(ColumnMetadata column)
        {
            return false;
        }

        /**
         * @return whether it gives an order, and {@link #withoutOrder} finds the same rows
         */
        public boolean isOrderedByValues()
        {
            return false;
        }

        /**
         * @return whether the query is run at ONE or LOCAL_ONE when a higher consistency level is asked for, as a top-K query is
         */
        public boolean readsOneReplica()
        {
            return false;
        }

        public boolean supportsSerialReads()
        {
            return true;
        }

        public void validateForFacets()
        {
        }

        /** The expression without the order of the rows, when it is the only restriction of the filter. */
        protected CustomExpression withoutOrder()
        {
            return this;
        }

        /**
         * Asks for the score of each row in its synthetic column, before the query runs.
         *
         * @return the column whose values give the rows the score that orders them, {@code null} if they have none
         */
        @Nullable
        public ColumnMetadata selectScore()
        {
            return null;
        }

        @Override
        public String toCQLString(Redaction redaction)
        {
            // the log of slow queries is written later, when the index or the table can have been dropped
            ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(table.id);
            Index index = cfs == null ? null : cfs.indexManager.getIndex(targetIndex);
            return String.format("expr(%s, %s)",
                                 ColumnIdentifier.maybeQuote(targetIndex.name),
                                 index == null ? "?" : index.customExpressionValueType());
        }

        @Override
        protected Kind kind()
        {
            return Kind.CUSTOM;
        }

        // Filtering by custom expressions isn't supported yet, so just accept any row
        @Override
        public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            return true;
        }
    }

    /**
     * The expression of a custom index that this node doesn't have yet. Nothing else can evaluate it, so a read with it
     * fails.
     */
    private static final class UnavailableExpression extends CustomExpression
    {
        private UnavailableExpression(TableMetadata table, IndexMetadata targetIndex, ByteBuffer value)
        {
            super(table, targetIndex, value);
        }

        @Override
        public boolean requiresIndex()
        {
            return true;
        }

        @Override
        public boolean hasIndexOnlyOperator()
        {
            return true;
        }

        @Override
        public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            throw new IndexNotAvailableException(metadata);
        }

        @Override
        public String toCQLString(Redaction redaction)
        {
            return String.format("expr(%s, ?)", ColumnIdentifier.maybeQuote(getTargetIndex().name));
        }
    }

    /**
     * A user defined filtering expression. These may be added to RowFilter programmatically by a
     * QueryHandler implementation. No concrete implementations are provided and adding custom impls
     * to the classpath is a task for operators (needless to say, this is something of a power
     * user feature). Care must also be taken to register implementations, via the static register
     * method during system startup. An implementation and its corresponding Deserializer must be
     * registered before sending or receiving any messages containing expressions of that type.
     * Use of custom filtering expressions in a mixed version cluster should be handled with caution
     * as the order in which types are registered is significant: if continuity of use during upgrades
     * is important, new types should registered last and obsoleted types should still be registered (
     * or dummy implementations registered in their place) to preserve consistent identifiers across
     * the cluster).
     * </p>
     * During serialization, the identifier for the Deserializer implementation is prepended to the
     * implementation specific payload. To deserialize, the identifier is read first to obtain the
     * Deserializer, which then provides the concrete expression instance.
     */
    public static abstract class UserExpression extends Expression
    {
        private static final DeserializerRegistry deserializers = new DeserializerRegistry();

        private static final class DeserializerRegistry
        {
            private final AtomicInteger counter = new AtomicInteger(0);
            private final ConcurrentMap<Integer, Deserializer> deserializers = new ConcurrentHashMap<>();
            private final ConcurrentMap<Class<? extends UserExpression>, Integer> registeredClasses = new ConcurrentHashMap<>();

            public void registerUserExpressionClass(Class<? extends UserExpression> expressionClass,
                                                    UserExpression.Deserializer deserializer)
            {
                int id = registeredClasses.computeIfAbsent(expressionClass, (cls) -> counter.getAndIncrement());
                deserializers.put(id, deserializer);

                logger.debug("Registered user defined expression type {} and serializer {} with identifier {}",
                             expressionClass.getName(), deserializer.getClass().getName(), id);
            }

            public Integer getId(UserExpression expression)
            {
                return registeredClasses.get(expression.getClass());
            }

            public Deserializer getDeserializer(int id)
            {
                return deserializers.get(id);
            }
        }

        public static abstract class Deserializer
        {
            protected abstract UserExpression deserialize(DataInputPlus in,
                                                          int version,
                                                          TableMetadata metadata) throws IOException;
        }

        public static void register(Class<? extends UserExpression> expressionClass, Deserializer deserializer)
        {
            deserializers.registerUserExpressionClass(expressionClass, deserializer);
        }

        private static UserExpression deserialize(DataInputPlus in, int version, TableMetadata metadata) throws IOException
        {
            int id = in.readInt();
            Deserializer deserializer = deserializers.getDeserializer(id);
            assert deserializer != null : "No user defined expression type registered with id " + id;
            return deserializer.deserialize(in, version, metadata);
        }

        private static void serialize(UserExpression expression, DataOutputPlus out, int version) throws IOException
        {
            Integer id = deserializers.getId(expression);
            assert id != null : "User defined expression type " + expression.getClass().getName() + " is not registered";
            out.writeInt(id);
            expression.serialize(out, version);
        }

        private static long serializedSize(UserExpression expression, int version)
        {   // 4 bytes for the expression type id
            return 4 + expression.serializedSize(version);
        }

        protected UserExpression(ColumnMetadata column, Operator operator, ByteBuffer value)
        {
            super(column, operator, value);
        }

        // a user expression evaluates itself, whatever its operator
        @Override
        public boolean requiresIndex()
        {
            return false;
        }

        @Override
        public boolean hasIndexOnlyOperator()
        {
            return false;
        }

        @Override
        protected Kind kind()
        {
            return Kind.USER;
        }

        protected abstract void serialize(DataOutputPlus out, int version) throws IOException;
        protected abstract long serializedSize(int version);
    }

    public static class Serializer
    {
        private static final int ORDERING_CURSOR_FLAG = 0x01;
        private static final int BM25_OPTIONS_FLAG = 0x02;
        private static final int BM25_EXTENDED_OPTIONS_FLAG = 0x04;

        public void serialize(RowFilter filter, DataOutputPlus out, int version) throws IOException
        {
            serialize(filter, out, version, false);
        }

        /**
         * @param filteredBySAI whether the replicas filter the read with SAI, which nodes below DS 10 get wrong for
         *                      some filters (see {@link RowFilter#dataStaxOnlyFeature(boolean)})
         */
        public void serialize(RowFilter filter, DataOutputPlus out, int version, boolean filteredBySAI) throws IOException
        {
            if (filteredBySAI && version < MessagingService.VERSION_DS_10)
            {
                String feature = filter.dataStaxOnlyFeature(!DseCompat.isPre40Layout(version), true);
                if (feature != null)
                    throw incompatibleVersion(version, feature);
            }

            if (version < MessagingService.VERSION_DS_10
                && filter.needsReconciliation && !filter.relaxable && filter.isMutableIntersection())
            {
                // nodes below DS 10 would relax a filter that the coordinator made strict, so it isn't sent to them
                markPeersBelowDS10(filter.expressions().get(0).column.ksName);
                throw serializationRefused(version, "nodes on that version don't apply it strictly");
            }

            checkSerializable(filter, version);

            boolean hasCursor = filter.orderingCursor != null;
            boolean hasBM25Options = filter.bm25Options.isDisjunctive();
            boolean hasBM25Extended = filter.bm25Options.hasExtendedWireOptions();
            // It was the "is for thrift" boolean, which is always false on versions without these flags.
            out.writeByte((hasCursor ? ORDERING_CURSOR_FLAG : 0)
                          | (hasBM25Options ? BM25_OPTIONS_FLAG : 0)
                          | (hasBM25Extended ? BM25_EXTENDED_OPTIONS_FLAG : 0));
            IndexHints.serializer.serialize(filter.indexHints, out, version); // hints first because the expressions might need them
            FilterElement.serializer.serialize(filter.root, out, version);
            OptimizerOptions.serializer.serialize(filter.optimizerOptions, out, version);
            if (hasCursor)
                ByteBufferUtil.writeWithVIntLength(filter.orderingCursor, out);
            if (hasBM25Options)
                filter.bm25Options.serialize(out);
            if (hasBM25Extended)
                filter.bm25Options.serializeExtended(out);
        }

        /**
         * Refuses to serialize the parts of a filter that need DS 23 (see {@link #dataStax23Feature()}) for the nodes that
         * don't support them. Nodes below DS 10 have checks of their own, for all the DataStax-only parts.
         */
        private static void checkSerializable(RowFilter filter, int version)
        {
            if (!MessagingService.supportsDataStax23Features(version))
            {
                boolean isUnchecked = version < MessagingService.VERSION_DS_10
                                      || DatabaseDescriptor.getNewFeaturePeerVersionCheck() == Config.NewFeaturePeerVersionCheck.none;
                String feature = isUnchecked ? filter.optionsFeature() : filter.dataStax23Feature();
                if (feature != null)
                    throw serializationRefused(version, feature + " needs DS 23");
            }
        }

        public RowFilter deserialize(DataInputPlus in, int version, TableMetadata metadata, boolean needsReconciliation) throws IOException
        {
            int flags = in.readByte();
            if (!MessagingService.supportsDataStax23Features(version))
                flags = 0;
            IndexHints indexHints = IndexHints.serializer.deserialize(in, version, metadata);
            FilterElement operation = FilterElement.serializer.deserialize(in, version, metadata, indexHints);
            OptimizerOptions optimizerOptions = OptimizerOptions.serializer.deserialize(in, version);
            ByteBuffer cursor = (flags & ORDERING_CURSOR_FLAG) != 0 ? ByteBufferUtil.readWithVIntLength(in) : null;
            boolean hasMinimum = (flags & BM25_OPTIONS_FLAG) != 0;
            boolean hasExtended = (flags & BM25_EXTENDED_OPTIONS_FLAG) != 0;
            BM25Options bm25Options = hasMinimum || hasExtended
                                      ? BM25Options.deserialize(in, hasMinimum, hasExtended)
                                      : BM25Options.NONE;
            return new RowFilter(operation, needsReconciliation, true, indexHints, optimizerOptions, bm25Options, cursor);
        }

        public long serializedSize(RowFilter filter, int version)
        {
            return 1 // flags
                   + IndexHints.serializer.serializedSize(filter.indexHints, version)
                   + FilterElement.serializer.serializedSize(filter.root, version)
                   + OptimizerOptions.serializer.serializedSize(filter.optimizerOptions, version)
                   + (filter.orderingCursor == null ? 0 : ByteBufferUtil.serializedSizeWithVIntLength(filter.orderingCursor))
                   + (filter.bm25Options.isDisjunctive() ? Integer.BYTES : 0)
                   + (filter.bm25Options.hasExtendedWireOptions() ? filter.bm25Options.extendedSerializedSize() : 0);
        }
    }
}
