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

package org.apache.cassandra.index.sai.plan;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Iterables;
import com.google.common.collect.ListMultimap;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.analyzer.PhraseQuery;
import org.apache.cassandra.index.sai.utils.TreeFormatter;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.serializers.ListSerializer;
import org.apache.cassandra.utils.Pair;

public class Operation
{
    public enum OperationType
    {
        AND, OR;

        public boolean apply(boolean a, boolean b)
        {
            switch (this)
            {
                case OR:
                    return a | b;

                case AND:
                    return a & b;

                default:
                    throw new AssertionError();
            }
        }
    }

    @VisibleForTesting
    protected static ListMultimap<ColumnMetadata, Expression> analyzeGroup(QueryController controller,
                                                                           OperationType op,
                                                                           List<RowFilter.Expression> expressions)
    {
        ListMultimap<ColumnMetadata, Expression> analyzed = ArrayListMultimap.create();
        Map<ColumnMetadata, Boolean> columnIsMultiExpression = new HashMap<>();

        // sort all of the expressions in the operation by name and priority of the logical operator
        // this gives us an efficient way to handle inequality and combining into ranges without extra processing
        // and converting expressions from one type to another.
        expressions.sort((a, b) -> {
            int cmp = a.column().compareTo(b.column());
            return cmp == 0 ? -Integer.compare(getPriority(a.operator()), getPriority(b.operator())) : cmp;
        });

        for (final RowFilter.Expression e : expressions)
        {
            IndexContext indexContext = controller.getContext(e);
            List<Expression> perColumn = analyzed.get(e.column());

            if (e.operator().isNullPredicate())
            {
                perColumn.add(new Expression(indexContext).add(e.operator(), e.getIndexValue()));
                continue;
            }
            Operator termOperator = e.operator().termOperator();
            if ((termOperator == Operator.ORDER_BY_ASC || termOperator == Operator.ORDER_BY_DESC)
                && e.getIndexValue().hasRemaining())
                continue;

            // filtered as it is (see FilterTree), without the CompositeType terms of an entries index, with the
            // analyzer of the = it negates for a != that no index serves, or with the function of a place
            if ((e instanceof RowFilter.MapComparisonExpression && !controller.isIndexScanned(indexContext))
                || e.operator().withoutNegation() == Operator.GEO
                || (e.operator() == Operator.NEQ && e.analyzer() != null))
            {
                perColumn.add(Expression.unindexed(indexContext, e));
                continue;
            }

            if (e.operator().isAnalyzerMatch() && PhraseQuery.isPhrase(indexContext, e.getIndexValue()))
            {
                PhraseQuery phrase = e.analyzer() instanceof PhraseQuery
                                     ? (PhraseQuery) e.analyzer() : new PhraseQuery(indexContext, e.getIndexValue());
                perColumn.add(Expression.phrase(indexContext, phrase, e.operator()));
                columnIsMultiExpression.put(e.column(), true);
                continue;
            }

            // The row filter has normalized these terms with the indexing analyzer. The query analyzer may split them.
            if (e.operator() == Operator.TOKEN_LIKE)
            {
                perColumn.add(patternExpression(indexContext, e));
                continue;
            }
            if (e.operator().isNormalized())
            {
                Expression previous = perColumn.isEmpty() ? null : Iterables.getLast(perColumn);
                if (op != OperationType.AND || previous == null || !previous.context.equals(indexContext)
                    || (!e.isOrderingExpression() && !previous.isLiteralTermRange()))
                {
                    previous = new Expression(indexContext);
                    perColumn.add(previous);
                }
                previous.add(e.operator().termOperator(), e.analyzer().queriedTokens().get(0));
                continue;
            }

            if (e.operator() == Operator.FUZZY || e.operator() == Operator.REGEX || e.operator().isNegatedPattern())
            {
                Expression pattern = patternExpression(indexContext, e);
                perColumn.add(e.operator().isNegatedPattern() ? Expression.notMatching(pattern) : pattern);
                columnIsMultiExpression.put(e.column(), Boolean.TRUE);
                continue;
            }

            AbstractAnalyzer.AnalyzerFactory analyzerFactory = indexContext.getQueryAnalyzerFactory();
            AbstractAnalyzer analyzer = analyzerFactory.create();
            try
            {
                analyzer.reset(e.getIndexValue());

                // EQ/LIKE_*/NOT_EQ can have multiple expressions e.g. text = "Hello World",
                // becomes text = "Hello" AND text = "World" because "space" is always interpreted as a split point (by analyzer),
                // CONTAINS/CONTAINS_KEY are always treated as multiple expressions since they currently only targetting
                // collections, NOT_EQ is made an independent expression only in case of pre-existing multiple EQ expressions, or
                // if there is no EQ operations and NOT_EQ is met or a single NOT_EQ expression present,
                // in such case we know exactly that there would be no more EQ/RANGE expressions for given column
                // since NOT_EQ has the lowest priority.
                // A slice on a map entry is always a range of its own, whose other bound is that of its key.
                boolean isMapSlice = e instanceof RowFilter.MapComparisonExpression && e.operator().isSlice();
                boolean isMultiExpression = !isMapSlice && columnIsMultiExpression.getOrDefault(e.column(), Boolean.FALSE);
                switch (e.operator())
                {
                    // case BM25: leave it at the default of `false`
                    case EQ:
                        // EQ operator will always be a multiple expression because it is being used by map entries
                        isMultiExpression = indexContext.isNonFrozenCollection();

                        // EQ wil behave like ANALYZER_MATCHES for analyzed columns if the analyzer supports EQ queries
                        isMultiExpression |= indexContext.isAnalyzed() && analyzerFactory.supportsEquals();
                        break;
                    case CONTAINS:
                    case CONTAINS_KEY:
                    case NOT_CONTAINS:
                    case NOT_CONTAINS_KEY:
                    // LIKE is only served by indexes without analyzer, so the no-op analyzer below yields exactly
                    // one token for the pattern: the pattern itself.
                    case LIKE_PREFIX:
                    case LIKE_SUFFIX:
                    case LIKE_CONTAINS:
                    case LIKE_MATCHES:
                    case ANALYZER_MATCHES:
                    case NOT_ANALYZER_MATCHES:
                    // Each condition on the elements of a collection can hold for a different one, so two bounds are
                    // never combined into a range.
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
                        isMultiExpression = true;
                        break;
                    case NEQ:
                        // NEQ operator will always be a multiple expression if it is the only operator
                        // (e.g. multiple NEQ expressions)
                        isMultiExpression = isMultiExpression || perColumn.isEmpty();
                        break;
                }
                if (isMultiExpression)
                    columnIsMultiExpression.put(e.column(), Boolean.TRUE);

                if (isMultiExpression)
                {
                    if (!analyzer.hasNext())
                    {
                        perColumn.add(Expression.withoutTerms(indexContext, e.operator()));
                    }
                    else if (e.operator() == Operator.NOT_CONTAINS || e.operator() == Operator.NOT_CONTAINS_KEY
                             || e.operator() == Operator.NOT_ANALYZER_MATCHES)
                    {
                        // The negation of a value of several terms is one expression holding all of them, not one
                        // per term: those would be ANDed, excluding the rows holding any of the terms
                        List<ByteBuffer> terms = remainingTerms(analyzer);
                        Expression negation = new Expression(indexContext).add(e.operator(), terms.get(0));
                        perColumn.add(terms.size() == 1 ? negation : negation.addAllTerms(terms));
                    }
                    else if (e.operator() == Operator.CONTAINS || e.operator() == Operator.CONTAINS_KEY)
                    {
                        // One expression per term, so that the index intersects the rows of the terms (in a
                        // disjunction too, see buildExpression), but each of them accepts only an element holding all
                        // the terms: the rows holding the terms in different elements don't hold the value
                        List<ByteBuffer> terms = remainingTerms(analyzer);
                        for (ByteBuffer term : terms)
                        {
                            Expression expression = new Expression(indexContext).add(e.operator(), term);
                            perColumn.add(terms.size() == 1 ? expression : expression.addAllTerms(terms));
                        }
                    }
                    else
                    {
                        // The hasNext implementation has a side effect, so we need to call next before calling hasNext
                        do
                        {
                            final ByteBuffer token = analyzer.next();
                            perColumn.add(new Expression(indexContext).add(e.operator(), token.duplicate()));
                        }
                        while (analyzer.hasNext());
                    }
                }
                else if (e instanceof RowFilter.GeoDistanceExpression)
                {
                    RowFilter.GeoDistanceExpression distance = ((RowFilter.GeoDistanceExpression) e);
                    Expression expression = new Expression(indexContext)
                                     .add(distance.getDistanceOperator(), distance.getDistance().duplicate())
                                     .add(Operator.BOUNDED_ANN, e.getIndexValue().duplicate());
                    perColumn.add(expression);
                }
                else
                // "range" or not-equals operator, combines both bounds together into the single expression,
                // if operation of the group is AND, otherwise we are forced to create separate expressions,
                // not-equals is combined with the range iff operator is AND.
                {
                    Expression range;
                    // An expression is combined with the previous one only if both have the same context. An
                    // index may serve NEQ but not the ranges (see IndexContext#supports), e.g. on a frozen tuple:
                    // for x != (1, 2) AND x > (0, 0) the NEQ has the context of the index and the range the context
                    // of the column without index, so they stay two expressions, the first one searched in the
                    // index and the second one applied as a filter.
                    if (perColumn.size() == 0
                        || op != OperationType.AND
                        || Iterables.getLast(perColumn).getOp().isNullPredicate()
                        || e instanceof RowFilter.MapComparisonExpression
                        || !Iterables.getLast(perColumn).context.equals(indexContext))
                    {
                        range = new Expression(indexContext);
                        perColumn.add(range);
                    }
                    else
                    {
                        range = Iterables.getLast(perColumn);
                    }

                    if (!TypeUtil.isLiteral(indexContext.getValidator()))
                    {
                        range.add(e.operator(), e.getIndexValue().duplicate());
                    }
                    else if (e instanceof RowFilter.MapComparisonExpression)
                    {
                        var map = (RowFilter.MapComparisonExpression) e;
                        var operator = map.operator();
                        switch (operator) {
                            case EQ:
                            case NEQ:
                                range.add(operator, map.getIndexValue().duplicate());
                                break;
                            case GT:
                            case GTE:
                                range.add(operator, map.getLowerBound().duplicate());
                                range.add(Operator.LTE, map.getUpperBound().duplicate());
                                break;
                            case LT:
                            case LTE:
                                range.add(Operator.GTE, map.getLowerBound().duplicate());
                                range.add(operator, map.getUpperBound().duplicate());
                                break;
                            default:
                                throw new InvalidRequestException("Unexpected operator: " + operator);
                        }
                    }
                    else
                    {
                        while (analyzer.hasNext())
                        {
                            ByteBuffer term = analyzer.next();
                            range.add(e.operator(), term.duplicate());
                        }
                    }
                }
            }
            finally
            {
                analyzer.end();
            }
        }

        return analyzed;
    }

    /**
     * Returns the expression of the pattern of the given restriction, without the negation if it has one.
     */
    private static Expression patternExpression(IndexContext indexContext, RowFilter.Expression e)
    {
        // The row filter has already normalized the pattern. Never tokenize it, nor the edit limit of a fuzzy term.
        ByteBuffer pattern = e.analyzer() == null ? e.getIndexValue() : e.analyzer().queriedTokens().get(0);
        Operator operator = e.operator().withoutNegation();
        if (operator != Operator.TOKEN_LIKE)
            return new Expression(indexContext).add(operator, pattern);

        Pair<Operator, ByteBuffer> specific = SingleColumnRestriction.LikeRestriction.toIndexedPattern(pattern);
        return new Expression(indexContext).add(specific.left, specific.right);
    }

    /**
     * Returns the single token a non-tokenizing analyzer makes of a literal, {@code null} if none.
     */
    static ByteBuffer analyzeLiteral(AbstractAnalyzer.AnalyzerFactory analyzerFactory, ByteBuffer literal)
    {
        AbstractAnalyzer analyzer = analyzerFactory.create();
        try
        {
            analyzer.reset(literal);
            return analyzer.hasNext() ? analyzer.next() : null;
        }
        finally
        {
            analyzer.end();
        }
    }

    private static List<ByteBuffer> remainingTerms(AbstractAnalyzer analyzer)
    {
        List<ByteBuffer> terms = new ArrayList<>();
        do
        {
            terms.add(analyzer.next().duplicate());
        }
        while (analyzer.hasNext());
        return terms;
    }

    private static int getPriority(org.apache.cassandra.cql3.Operator op)
    {
        switch (op.termOperator())
        {
            case EQ:
                return 7;

            case CONTAINS:
            case CONTAINS_KEY:
                return 6;

            case LIKE_PREFIX:
            case LIKE_SUFFIX:
            case LIKE_CONTAINS:
            case LIKE_MATCHES:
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
            case REGEX:
            case FUZZY:
                return 5;

            case GTE:
            case GT:
                return 4;

            case LTE:
            case LT:
                return 3;

            case NOT_CONTAINS:
            case NOT_CONTAINS_KEY:
                return 2;

            case NEQ:
                return 1;

            default:
                return 0;
        }
    }

    /**
     * Returns the mutable (non-primary key) columns of the given expressions with expressions that aren't served by
     * index scans, either because their column isn't indexed, or because the user-provided hints exclude its index.
     * Those columns might have been updated on different replicas, whether their indexed counterparts are repaired or
     * not (CASSANDRA-20189). Only non-strict filtering uses them, so a strict tree gets none.
     */
    private static Set<ColumnMetadata> unindexedColumns(QueryController controller, ListMultimap<ColumnMetadata, Expression> expressions, boolean isStrict)
    {
        if (isStrict)
            return Collections.emptySet();

        Set<ColumnMetadata> unindexed = null;
        for (Map.Entry<ColumnMetadata, Expression> entry : expressions.entries())
        {
            ColumnMetadata column = entry.getKey();
            if (column.isPrimaryKeyColumn() || controller.isIndexScanned(entry.getValue()))
                continue;

            if (unindexed == null)
                unindexed = new HashSet<>();
            unindexed.add(column);
        }
        return unindexed == null ? Collections.emptySet() : unindexed;
    }

    /**
     * An IN on a partition key column under OR, or the equality to one of its elements. It compares whole values, so an
     * index with an analyzer doesn't serve it (see {@code StorageAttachedIndex#supportsExpression}).
     */
    public static class WholeKeyExpression extends RowFilter.SimpleExpression
    {
        private WholeKeyExpression(ColumnMetadata column, Operator operator, ByteBuffer value)
        {
            super(column, operator, value, null, null);
        }
    }

    public static abstract class Node
    {
        ListMultimap<ColumnMetadata, Expression> expressionMap;

        boolean canFilter()
        {
            return (expressionMap != null && !expressionMap.isEmpty()) || !children().isEmpty() ;
        }

        List<Node> children()
        {
            return Collections.emptyList();
        }

        void add(Node child)
        {
            throw new UnsupportedOperationException();
        }

        RowFilter.Expression expression()
        {
            throw new UnsupportedOperationException();
        }

        /**
         * Analyze the tree, potentially flattening it and storing the result in expressionMap.
         */
        abstract void analyze(QueryController controller);

        /**
         * @param controller the controller of the query
         * @param isStrict whether the intersections can be strictly evaluated (see {@link QueryController#usesStrictFiltering()})
         */
        abstract FilterTree filterTree(QueryController controller, boolean isStrict);

        abstract Plan.KeysIteration plan(QueryController controller);

        /**
         * Whether the plan searches the indexes of this node, by the rules the coordinator validates the query with
         * (see {@code StorageAttachedIndexQueryPlan#searchesIndexes}): a conjunction with an index scanned expression,
         * or a disjunction where every expression is index scanned and every nested operation uses the indexes.
         */
        boolean usesIndexes(QueryController controller)
        {
            if (expressionMap != null)
            {
                for (Expression expression : expressionMap.values())
                    if (controller.isIndexScanned(expression))
                        return true;
            }
            for (Node child : children())
                if (child.canFilter() && child.usesIndexes(controller))
                    return true;
            return false;
        }

        static Node buildTree(QueryController controller, RowFilter.FilterElement filterOperation)
        {
            return buildTree(controller, filterOperation, false);
        }

        private static Node buildTree(QueryController controller, RowFilter.FilterElement filterOperation, boolean isUnderOr)
        {
            boolean isDisjunction = filterOperation.isDisjunction();
            isUnderOr |= isDisjunction;
            OperatorNode node = isDisjunction ? new OrNode() : new AndNode();
            for (RowFilter.Expression expression : filterOperation.expressions())
                node.add(buildExpression(controller, comparingWholeKeys(expression, isUnderOr), isDisjunction));
            for (RowFilter.FilterElement child : filterOperation.children())
                node.add(buildTree(controller, child, isUnderOr));
            return node;
        }

        /**
         * Returns the given expression, as a {@link WholeKeyExpression} if it's an IN on a partition key column under OR.
         */
        static RowFilter.Expression comparingWholeKeys(RowFilter.Expression expression, boolean isUnderOr)
        {
            return isUnderOr && expression.operator() == Operator.IN && expression.column().isPartitionKey()
                   ? new WholeKeyExpression(expression.column(), Operator.IN, expression.getIndexValue())
                   : expression;
        }

        static Node buildExpression(QueryController controller, RowFilter.Expression expression, boolean isDisjunction)
        {
            if (expression.operator() == Operator.IN)
            {
                OperatorNode node = new OrNode();
                int size = ListSerializer.readCollectionSize(expression.getIndexValue(), ByteBufferAccessor.instance);
                int offset = ListSerializer.sizeOfCollectionSize();
                for (int index = 0; index < size; index++)
                {
                    // a null element (which a coordinator of another version can send) matches nothing
                    int length = ByteBufferAccessor.instance.getInt(expression.getIndexValue(), offset);
                    if (length >= 0)
                        node.add(new ExpressionNode(inElement(expression, offset)));
                    offset += TypeSizes.INT_SIZE + Math.max(0, length);
                }
                if (node.children().size() == 1)
                    return node.children().get(0);
                if (node.children().isEmpty())
                    return new EmptyNode();
                return node;
            }
            else if (isDisjunction && (expression.operator() == Operator.ANALYZER_MATCHES ||
                                       (expression.operator() == Operator.EQ ||
                                        expression.operator() == Operator.CONTAINS ||
                                        expression.operator() == Operator.CONTAINS_KEY) && controller.getContext(expression).isAnalyzed()))
            {
                // In case of having a tokenizing query_analyzer (such as NGram) with OR, we need to split the
                // expression into multiple expressions and intersect them (for CONTAINS, see analyzeGroup).
                // The additional node in case of no tokenization will be taken care of in Plan.Factory#intersection()
                OperatorNode node = new AndNode();
                node.add(new ExpressionNode(expression));
                return node;
            }
            else if (expression.isCustom())
                return new KeyFilterNode((RowFilter.CustomExpression) expression);
            else
                return new ExpressionNode(expression);
        }

        /**
         * Returns the equality to the first element of an IN restriction, which is searched like those to its other
         * elements (see {@link #buildExpression}), or {@code null} if it has no element, as it then matches nothing.
         */
        static RowFilter.Expression firstInElement(RowFilter.Expression expression)
        {
            int size = ListSerializer.readCollectionSize(expression.getIndexValue(), ByteBufferAccessor.instance);
            int offset = ListSerializer.sizeOfCollectionSize();
            for (int index = 0; index < size; index++)
            {
                int length = ByteBufferAccessor.instance.getInt(expression.getIndexValue(), offset);
                if (length >= 0)
                    return inElement(expression, offset);
                offset += TypeSizes.INT_SIZE;
            }
            return null;
        }

        private static RowFilter.Expression inElement(RowFilter.Expression expression, int offset)
        {
            ByteBuffer value = ListSerializer.readValue(expression.getIndexValue(), ByteBufferAccessor.instance, offset);
            if (expression instanceof WholeKeyExpression)
                return new WholeKeyExpression(expression.column(), Operator.EQ, value);

            return new RowFilter.SimpleExpression(expression.column(),
                                                  Operator.EQ,
                                                  value,
                                                  expression.analyzer(),
                                                  expression.annOptions());
        }

        Node analyzeTree(QueryController controller)
        {
            analyze(controller);
            return this;
        }

        @VisibleForTesting
        FilterTree buildFilter(QueryController controller)
        {
            return buildFilter(controller, controller.usesStrictFiltering());
        }

        @VisibleForTesting
        FilterTree buildFilter(QueryController controller, boolean isStrict)
        {
            analyze(controller);
            return filterTree(controller, isStrict);
        }

        /**
         * Formats the whole operation tree as a pretty tree.
         */
        public final String toStringRecursive()
        {
            TreeFormatter<Node> formatter = new TreeFormatter<>(Node::toString, Node::children);
            return formatter.format(this);
        }
    }

    static abstract class OperatorNode extends Node
    {
        List<Node> children = new ArrayList<>();

        @Override
        public List<Node> children()
        {
            return children;
        }

        @Override
        public void add(Node child)
        {
            children.add(child);
        }

        abstract protected OperationType operationType();
        abstract protected Plan.Builder planBuilder(QueryController controller);

        // expression list is the children that are leaf nodes... we could figure that out here...
        @Override
        public void analyze(QueryController controller)
        {
            // This operation flattens the tree where possible and stores the result in expressionMap
            List<RowFilter.Expression> expressionList = new ArrayList<>();
            for (Node child : children)
            {
                if (child instanceof ExpressionNode)
                    expressionList.add(child.expression());
                else
                    child.analyze(controller);
            }
            expressionMap = analyzeGroup(controller, operationType(), expressionList);
        }

        @Override
        FilterTree filterTree(QueryController controller, boolean isStrict)
        {
            assert expressionMap != null;
            FilterTree tree = new FilterTree(operationType(), expressionMap, isStrict, controller.queryContext(), controller.command().nowInSec(), unindexedColumns(controller, expressionMap, isStrict));
            for (Node child : children())
                if (child.canFilter())
                    tree.addChild(child.filterTree(controller, isStrict));
            return tree;
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            var builder = planBuilder(controller);
            if (!expressionMap.isEmpty())
                controller.buildPlanForExpressions(builder, expressionMap.values());
            for (Node child : children)
                if (child.canFilter())
                    builder.add(child.plan(controller));
            return builder.build();
        }
    }

    public static class AndNode extends OperatorNode
    {
        @Override
        protected OperationType operationType()
        {
            return OperationType.AND;
        }

        @Override
        protected Plan.Builder planBuilder(QueryController controller)
        {
            return controller.planFactory.intersectionBuilder();
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            if (controller.usesStrictFiltering())
                return super.plan(controller);

            // The intersection can't be strictly evaluated on local data (CASSANDRA-19018)
            List<Plan.KeysIteration> childPlans = new ArrayList<>(children.size());
            for (Node child : children)
                if (child.canFilter())
                    childPlans.add(child.plan(controller));
            return controller.buildNonStrictIntersectionPlan(expressionMap.values(), childPlans);
        }

        @Override
        public String toString()
        {
            return "AndNode";
        }
    }

    public static class OrNode extends OperatorNode
    {
        @Override
        protected OperationType operationType()
        {
            return OperationType.OR;
        }

        @Override
        protected Plan.Builder planBuilder(QueryController controller)
        {
            return controller.planFactory.unionBuilder();
        }

        @Override
        boolean usesIndexes(QueryController controller)
        {
            if (!canFilter())
                return false;
            if (expressionMap != null)
            {
                for (Expression expression : expressionMap.values())
                    if (!controller.isIndexScanned(expression))
                        return false;
            }
            for (Node child : children())
                if (child.canFilter() && !child.usesIndexes(controller))
                    return false;
            return true;
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            // the rows come from the other indexes of the query, and are filtered (without searching the indexes of
            // this disjunction, whose expressions the coordinator doesn't validate for an index search)
            if (!usesIndexes(controller))
                return controller.planFactory.everything;
            return super.plan(controller);
        }

        @Override
        public String toString()
        {
            return "OrNode";
        }
    }

    public static class ExpressionNode extends Node
    {
        RowFilter.Expression expression;

        @Override
        public void analyze(QueryController controller)
        {
            expressionMap = analyzeGroup(controller, OperationType.AND, Collections.singletonList(expression));
        }

        @Override
        FilterTree filterTree(QueryController controller, boolean isStrict)
        {
            assert expressionMap != null;
            return new FilterTree(OperationType.AND, expressionMap, isStrict, controller.queryContext(), controller.command().nowInSec(), unindexedColumns(controller, expressionMap, isStrict));
        }

        public ExpressionNode(RowFilter.Expression expression)
        {
            this.expression = expression;
        }

        @Override
        public RowFilter.Expression expression()
        {
            return expression;
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            assert canFilter() : "Cannot process query with no expressions";
            Plan.Builder builder = controller.planFactory.intersectionBuilder();
            controller.buildPlanForExpressions(builder, expressionMap.values());
            return builder.build();
        }

        @Override
        public String toString()
        {
            return "ExpressionNode{expression=" + expression + '}';
        }
    }

    /**
     * The custom expression of another index, see {@link KeyFilter}.
     */
    static class KeyFilterNode extends Node
    {
        private final RowFilter.CustomExpression expression;

        KeyFilterNode(RowFilter.CustomExpression expression)
        {
            this.expression = expression;
        }

        @Override
        boolean canFilter()
        {
            return true;
        }

        @Override
        void analyze(QueryController controller)
        {
        }

        @Override
        FilterTree filterTree(QueryController controller, boolean isStrict)
        {
            return new FilterTree(OperationType.AND, ArrayListMultimap.create(), isStrict, controller.queryContext(), controller.command().nowInSec(), Collections.emptySet())
            {
                @Override
                boolean isSatisfiedBy(DecoratedKey key, Unfiltered currentCluster, Row staticRow, boolean staticRowOnly)
                {
                    return currentCluster != null && currentCluster.isRow() && !staticRowOnly &&
                           expression.isSatisfiedBy(controller.metadata(), key, (Row) currentCluster, controller.command().nowInSec());
                }
            };
        }

        @Override
        boolean usesIndexes(QueryController controller)
        {
            return true;
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            return controller.buildKeyFilterPlan(expression);
        }

        @Override
        public String toString()
        {
            return "KeyFilterNode{expression=" + expression + '}';
        }
    }

    public static class EmptyNode extends Node
    {
        // A FilterTree that filters out all rows
        private static final FilterTree EMPTY_TREE = new FilterTree(OperationType.OR, ArrayListMultimap.create(), true, null, 0, Collections.emptySet());

        @Override
        boolean canFilter()
        {
            return true;
        }

        @Override
        void analyze(QueryController controller)
        {
        }

        @Override
        FilterTree filterTree(QueryController controller, boolean isStrict)
        {
            return EMPTY_TREE;
        }

        @Override
        boolean usesIndexes(QueryController controller)
        {
            return true;
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            return controller.planFactory.nothing;
        }

        @Override
        public String toString()
        {
            return "EmptyNode";
        }
    }

}
