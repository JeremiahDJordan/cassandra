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

package org.apache.cassandra.cql3.restrictions;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import com.google.common.base.CharMatcher;
import com.google.common.base.Joiner;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.Constants;
import org.apache.cassandra.cql3.DocumentPath;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.Ordering;
import org.apache.cassandra.cql3.PathRelation;
import org.apache.cassandra.cql3.QualifiedName;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.Relation;
import org.apache.cassandra.cql3.Term;
import org.apache.cassandra.cql3.VariableSpecifications;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.cql3.WhereClause.ContainerElement;
import org.apache.cassandra.cql3.WhereClause.ExpressionElement;
import org.apache.cassandra.cql3.WhereClause.ElementsElement;
import org.apache.cassandra.cql3.WhereClause.NotElement;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.db.filter.BM25Options;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.geo.PointArea;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.query.FilterLimits;
import org.apache.cassandra.index.json.query.SearchWriter;
import org.apache.cassandra.index.sai.geo.GeoPredicate;
import org.apache.cassandra.index.sai.geo.GeoShape;
import org.apache.cassandra.index.sai.geo.GeoUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * All that a SELECT asks of the documents of a column: the conditions on their paths, the order, and the value of an {@code expr()} on the same column.
 * For the rest of the statement it is one custom expression on the index that answers it.
 */
public final class DocumentSearch extends CustomIndexExpression
{
    public static final String OTHER_RESTRICTION = "Beside the conditions on documents a query on a JSON index can only restrict the full partition key or its token, also with ALLOW FILTERING";

    private static final int MAX_NUMBER_LENGTH = 1000;
    private static final Pattern PHRASE = Pattern.compile("\\s*\"([^\"]*)\"(?:~([0-9]{1,9}))?\\s*", Pattern.DOTALL);

    /** Of the top level, all of which have to hold. */
    private final List<ExpressionElement> conditions;
    /** Without those by an expression that the search has nothing to do with. */
    private final List<Ordering.Raw> orderings;

    @Nullable
    private Term expression;
    private List<Condition> prepared;
    private int conditionCount;
    /** {@code null} without one. */
    @Nullable
    private Order order;
    private List<Function> functions;

    private interface Condition
    {
        /**
         * @return the text of the condition for the index
         */
        String write(QueryOptions options);
    }

    private interface Order
    {
        String write(QueryOptions options, BM25Options bm25Options);
    }

    /**
     * A statement without what the search has of it.
     */
    public static final class Rest
    {
        public final WhereClause where;
        public final List<Ordering.Raw> orderings;

        private Rest(WhereClause where, List<Ordering.Raw> orderings)
        {
            this.where = where;
            this.orderings = orderings;
        }
    }

    private DocumentSearch(QualifiedName index, @Nullable Term.Raw expression, List<ExpressionElement> conditions, List<Ordering.Raw> orderings, boolean isFilterOfOrdering, boolean internal)
    {
        super(index, expression, isFilterOfOrdering, internal);
        this.conditions = conditions;
        this.orderings = orderings;
    }

    /**
     * @return the clauses with one expression in the place of all that is about documents, or {@code null} if nothing is
     */
    @Nullable
    public static Rest extract(TableMetadata table, WhereClause where, List<Ordering.Raw> orderings, IndexRegistry registry, IndexHints hints)
    {
        List<ExpressionElement> conditions = new ArrayList<>();
        List<ExpressionElement> others = new ArrayList<>();
        List<CustomIndexExpression> expressions = new ArrayList<>();
        List<DocumentPath> paths = new ArrayList<>();
        for (ExpressionElement element : where.root().conjunctiveForm().children())
        {
            int before = paths.size();
            addPaths(element, table, paths);
            if (!element.expressions().isEmpty() && !(element instanceof ContainerElement))
                expressions.addAll(element.expressions());
            else if (paths.size() == before)
                others.add(element);
            else
            {
                checkIsAboutDocuments(element, table);
                conditions.add(element);
            }
        }
        boolean isOrderedByPath = false;
        boolean isOrderedByOther = false;
        boolean isOrderedByKey = !orderings.isEmpty();
        for (Ordering.Raw ordering : orderings)
        {
            if (ordering.expression() instanceof Ordering.Raw.DocumentGeoDistance)
            {
                ((Ordering.Raw.DocumentGeoDistance) ordering.expression()).path.checkIsInDocument(table);
                throw invalidRequest("ORDER BY %s is not supported on document paths", GeoPredicate.GEO_DISTANCE);
            }
            if (ordering.expression() instanceof Ordering.Raw.DocumentField)
            {
                paths.add(((Ordering.Raw.DocumentField) ordering.expression()).path);
                isOrderedByPath = true;
            }
            else if (ordering.expression() instanceof Ordering.Raw.DocumentWords)
            {
                paths.addAll(((Ordering.Raw.DocumentWords) ordering.expression()).paths);
                isOrderedByPath = true;
            }
            else if (!(ordering.expression() instanceof Ordering.Raw.SingleColumn))
                isOrderedByOther = true;
            isOrderedByKey &= ordering.expression() instanceof Ordering.Raw.SingleColumn && isOfKey((Ordering.Raw.SingleColumn) ordering.expression(), table);
        }
        // the index has to order the rows of expr() by the key itself
        ColumnMetadata searched = paths.isEmpty() && isOrderedByKey && expressions.size() == 1 ? columnOf(expressions.get(0), table, registry) : null;
        if (paths.isEmpty() && searched == null)
            return null;

        checkFalse(isOrderedByPath && isOrderedByOther, "ORDER BY can't have a document path beside an order by a column with ANN OF, BM25 OF or GEO_DISTANCE");
        checkFalse(expressions.size() > 1, IndexRestrictions.MULTIPLE_EXPRESSIONS);
        ColumnMetadata column = paths.isEmpty() ? searched : table.getExistingColumn(paths.get(0).column);
        for (DocumentPath path : paths)
        {
            path.checkIsInDocument(table);
            checkTrue(path.column.equals(column.name), "A query can search the documents of one column, but not those of %s and %s", column.name, path.column);
        }

        AbstractJsonIndex index = index(table, column, conditions, orderings, expressions, registry, hints);
        DocumentSearch search = new DocumentSearch(new QualifiedName(table.keyspace, index.getIndexMetadata().name),
                                                   expressions.isEmpty() ? null : expressions.get(0).valueRaw,
                                                   conditions,
                                                   isOrderedByOther ? List.of() : List.copyOf(orderings),
                                                   false, !expressions.isEmpty() && expressions.get(0).internal);
        others.add(new WhereClause.CustomIndexExpressionElement(search));
        return new Rest(WhereClause.ofAll(others), isOrderedByOther ? orderings : List.of());
    }

    private static boolean isOfKey(Ordering.Raw.SingleColumn ordering, TableMetadata table)
    {
        ColumnMetadata column = table.getColumn(ordering.column());
        return column != null && column.isPrimaryKeyColumn() && ordering.isPlain();
    }

    /**
     * @return the column with the documents of the index, or {@code null} if it is another kind of index
     */
    @Nullable
    private static ColumnMetadata columnOf(CustomIndexExpression expression, TableMetadata table, IndexRegistry registry)
    {
        IndexMetadata metadata = table.indexes.get(expression.targetIndex.getName()).orElse(null);
        Index index = metadata == null ? null : registry.getIndex(metadata);
        return index instanceof AbstractJsonIndex ? ((AbstractJsonIndex) index).column() : null;
    }

    private static void addPaths(ExpressionElement element, TableMetadata table, List<DocumentPath> paths)
    {
        if (element instanceof NotElement)
            addPaths(((NotElement) element).child(), table, paths);
        else if (element instanceof ElementsElement)
        {
            paths.add(((ElementsElement) element).array());
            addPaths(((ElementsElement) element).child(), table, paths);
        }
        else if (element instanceof ContainerElement)
        {
            for (ExpressionElement child : ((ContainerElement) element).children())
                addPaths(child, table, paths);
        }
        else
        {
            for (Relation relation : element.relations())
            {
                if (isOnDocument(relation, table))
                {
                    PathRelation pathRelation = (PathRelation) relation;
                    pathRelation.checkIsOnDocuments(table);
                    if (pathRelation.geo == GeoRestriction.Kind.INTERSECTS || pathRelation.geo == GeoRestriction.Kind.CONTAINS)
                        throw invalidRequest("%s is not supported on document paths", pathRelation.geo.function);
                    paths.addAll(pathRelation.paths);
                }
            }
        }
    }

    private static boolean isOnDocument(Relation relation, TableMetadata table)
    {
        return relation instanceof PathRelation && ((PathRelation) relation).isOnDocument(table);
    }

    /**
     * An index of documents can't answer a part of an OR or a NOT.
     */
    private static void checkIsAboutDocuments(ExpressionElement element, TableMetadata table)
    {
        if (element instanceof NotElement)
            checkIsAboutDocuments(((NotElement) element).child(), table);
        else if (element instanceof ElementsElement)
            checkIsAboutDocuments(((ElementsElement) element).child(), table);
        else if (element instanceof ContainerElement)
        {
            for (ExpressionElement child : ((ContainerElement) element).children())
                checkIsAboutDocuments(child, table);
        }
        else
        {
            checkTrue(element.expressions().isEmpty(), "expr() can only be combined with other conditions by AND, and not be in an OR or a NOT");
            for (Relation relation : element.relations())
                checkTrue(isOnDocument(relation, table), "%s can't be in an OR or a NOT with a condition on a document path. A condition on the partition key can stand beside them, as in id = 1 AND (doc.a = 1 OR doc.b = 2)", relation);
        }
    }

    private static AbstractJsonIndex index(TableMetadata table, ColumnMetadata column, List<ExpressionElement> conditions, List<Ordering.Raw> orderings, List<CustomIndexExpression> expressions,
                                           IndexRegistry registry, IndexHints hints)
    {
        if (!expressions.isEmpty())
        {
            QualifiedName name = expressions.get(0).targetIndex;
            IndexMetadata metadata = table.indexes.get(name.getName()).orElseThrow(() -> IndexRestrictions.indexNotFound(name, table));
            Index index = registry.getIndex(metadata);
            checkTrue(isOf(column, index),
                      "expr(%s, ..) can't be combined with a condition or an order on a path of %s, as it isn't an index of the documents of this column", name.getName(), column.name);
            return (AbstractJsonIndex) index;
        }

        Words words = new Words(table);
        for (ExpressionElement condition : conditions)
            words.add(condition);
        for (Ordering.Raw ordering : orderings)
        {
            if (ordering.expression() instanceof Ordering.Raw.DocumentWords)
                words.paths.addAll(paths(((Ordering.Raw.DocumentWords) ordering.expression()).paths));
        }
        List<AbstractJsonIndex> ofColumn = new ArrayList<>();
        for (Index index : registry.listNotExcludedIndexes(hints))
        {
            if (isOf(column, index))
                ofColumn.add((AbstractJsonIndex) index);
        }
        checkFalse(ofColumn.isEmpty(), "Conditions and orders on paths of %s need a JSON index on this column", column.name);

        List<AbstractJsonIndex> able = new ArrayList<>();
        for (AbstractJsonIndex index : ofColumn)
        {
            if (words.missingIn(index) == null)
                able.add(index);
        }
        if (able.isEmpty())
            throw new InvalidRequestException(String.format("Words can't be searched at %s.%s, as the path is not in the %s of the index %s",
                                                            column.name, words.missingIn(ofColumn.get(0)), AbstractJsonIndex.TEXT_PATHS_OPTION, ofColumn.get(0).getIndexMetadata().name));
        int highest = 0;
        for (AbstractJsonIndex index : able)
            highest = Math.max(highest, rank(index, hints));
        AbstractJsonIndex best = null;
        List<String> equallyGood = new ArrayList<>();
        for (AbstractJsonIndex index : able)
        {
            if (rank(index, hints) < highest)
                continue;
            equallyGood.add(index.getIndexMetadata().name);
            int comparison = best == null ? 1 : Boolean.compare(words.hasPatternPaths(index), words.hasPatternPaths(best));
            if (comparison > 0 || comparison == 0 && index.getIndexMetadata().name.compareTo(best.getIndexMetadata().name) < 0)
                best = index;
        }
        // the indexes can cut the texts in different ways
        checkFalse(!words.paths.isEmpty() && equallyGood.size() > 1, "The indexes %s can all search these words. Name one of them in included_indexes", Joiner.on(", ").join(equallyGood));
        return best;
    }

    private static boolean isOf(ColumnMetadata column, Index index)
    {
        if (!(index instanceof AbstractJsonIndex))
            return false;
        // it can have the column as it was before it got its mask
        ColumnMetadata indexed = ((AbstractJsonIndex) index).column();
        return indexed != null && indexed.name.equals(column.name);
    }

    private static int rank(AbstractJsonIndex index, IndexHints hints)
    {
        return (hints.includes(index) ? 2 : 0) + (index.isBuilt() ? 1 : 0);
    }

    /**
     * The paths that a search needs in the options of its index, or is faster with.
     */
    private static final class Words
    {
        private final TableMetadata table;
        private final List<String> paths = new ArrayList<>();
        private final List<String> patternPaths = new ArrayList<>();

        private Words(TableMetadata table)
        {
            this.table = table;
        }

        private boolean hasPatternPaths(AbstractJsonIndex index)
        {
            for (String path : patternPaths)
            {
                if (!index.hasPatternPath(path))
                    return false;
            }
            return true;
        }

        private void add(ExpressionElement element)
        {
            if (element instanceof NotElement)
                add(((NotElement) element).child());
            else if (element instanceof ElementsElement)
                add(((ElementsElement) element).child());
            else if (element instanceof ContainerElement)
            {
                for (ExpressionElement child : ((ContainerElement) element).children())
                    add(child);
            }
            else
            {
                for (Relation relation : element.relations())
                    add((PathRelation) relation);
            }
        }

        private void add(PathRelation relation)
        {
            if (relation.form != PathRelation.Form.VALUE)
                return;
            Operator operator = relation.operator();
            boolean isOfWords = operator == Operator.ANALYZER_MATCHES || operator.isTokenPattern();
            // these are refused with an error of their own
            if (isOfWords && relation.paths.get(0).isInElement())
                return;
            if (!isOfWords && operator != Operator.LIKE && operator != Operator.REGEX)
                return;
            for (DocumentPath path : relation.paths)
                (isOfWords ? paths : patternPaths).add(isOfWords ? SearchWriter.path(path.names()) : EscapedPaths.withoutPositions(SearchWriter.path(namesFromDocument(path))));
        }

        /**
         * @return the names on the way to the value, without the arrays in between
         */
        private static List<String> namesFromDocument(DocumentPath path)
        {
            List<String> names = path.isInElement() ? new ArrayList<>(namesFromDocument(path.array())) : new ArrayList<>();
            names.addAll(path.names());
            return names;
        }

        /**
         * @return a path that isn't in the text paths of the index, {@code null} if all are
         */
        @Nullable
        private String missingIn(AbstractJsonIndex index)
        {
            for (String path : paths)
            {
                if (index.textPaths() == null || index.textPaths().indexOf(path) < 0)
                    return path;
            }
            return null;
        }
    }

    @Override
    CustomIndexExpression copy(boolean isFilterOfOrdering)
    {
        return new DocumentSearch(targetIndex, valueRaw, conditions, orderings, isFilterOfOrdering, internal);
    }

    @Override
    public void prepareValue(TableMetadata table, AbstractType<?> expressionType, VariableSpecifications boundNames)
    {
        DocumentValue.Context context = new DocumentValue.Context(table, boundNames);
        if (valueRaw != null)
            expression = context.prepare(valueRaw, "custom index expression", expressionType);
        prepared = new ArrayList<>(conditions.size());
        int[] count = new int[1];
        for (ExpressionElement condition : conditions)
            prepared.add(prepare(condition, 0, count, context));
        conditionCount = count[0];
        order = orderings.isEmpty() ? null : prepareOrder(context);
        functions = context.functions;
    }

    private static Condition prepare(ExpressionElement element, int depth, int[] count, DocumentValue.Context context)
    {
        checkTrue(depth <= FilterLimits.MAX_DEPTH, "More than %d nested AND, OR and NOT", FilterLimits.MAX_DEPTH);
        if (element instanceof NotElement)
        {
            Condition negated = prepare(((NotElement) element).child(), depth + 1, count, context);
            return options -> SearchWriter.not(negated.write(options));
        }
        if (element instanceof ElementsElement)
        {
            checkIsAboutOneThing((ElementsElement) element);
            String array = SearchWriter.path(((ElementsElement) element).array().names());
            Condition ofElement = prepare(((ElementsElement) element).child(), depth + 1, count, context);
            return options -> SearchWriter.condition(array, "$elemMatch", ofElement.write(options));
        }
        if (element instanceof ContainerElement)
        {
            List<Condition> members = new ArrayList<>();
            for (ExpressionElement child : ((ContainerElement) element).children())
                members.add(prepare(child, depth + 1, count, context));
            boolean isOr = element.isDisjunction();
            return options -> isOr ? SearchWriter.or(writeAll(members, options)) : SearchWriter.and(writeAll(members, options));
        }
        checkTrue(++count[0] <= FilterLimits.MAX_CLAUSES, "More than %d conditions on documents", FilterLimits.MAX_CLAUSES);
        return prepare((PathRelation) element.relations().get(0), context);
    }

    /**
     * An element has members or is a value, and with a condition on both none could match.
     */
    private static void checkIsAboutOneThing(ElementsElement elements)
    {
        List<DocumentPath> paths = new ArrayList<>();
        addPathsOfElement(elements.child(), paths);
        boolean isOfElement = paths.get(0).toString().isEmpty();
        for (DocumentPath path : paths)
            checkTrue(path.toString().isEmpty() == isOfElement, "The conditions in CONTAINS (..) on %s can be on members of the element or on the element itself, but not on both", elements.array().fullName());
    }

    private static void addPathsOfElement(ExpressionElement element, List<DocumentPath> paths)
    {
        if (element instanceof NotElement)
            addPathsOfElement(((NotElement) element).child(), paths);
        else if (element instanceof ElementsElement)
            paths.add(((ElementsElement) element).array());
        else if (element instanceof ContainerElement)
        {
            for (ExpressionElement child : ((ContainerElement) element).children())
                addPathsOfElement(child, paths);
        }
        else
            paths.addAll(((PathRelation) element.relations().get(0)).paths);
    }

    private static List<String> paths(List<DocumentPath> written)
    {
        List<String> paths = new ArrayList<>(written.size());
        for (DocumentPath path : written)
            paths.add(SearchWriter.path(path.names()));
        return paths;
    }

    private static List<String> writeAll(List<Condition> conditions, QueryOptions options)
    {
        List<String> written = new ArrayList<>(conditions.size());
        for (Condition condition : conditions)
            written.add(condition.write(options));
        return written;
    }

    private static Condition prepare(PathRelation relation, DocumentValue.Context context)
    {
        List<String> paths = paths(relation.paths);
        String path = paths.get(0);
        String name = relation.paths.get(0).fullName();
        Operator operator = relation.operator();
        checkFalse(relation.paths.get(0).isInElement() && (operator == Operator.ANALYZER_MATCHES || operator.isTokenPattern()),
                   "Words can't be searched in one element of an array, as in %s. Without [*] and outside of CONTAINS they are found in all elements", name);
        switch (relation.form)
        {
            case MISSING:
                return options -> SearchWriter.condition(path, "$exists", operator == Operator.IS_NULL ? "false" : "true");
            case LENGTH:
                DocumentValue length = DocumentValue.ofType(relation.getValue(), "collection_count(" + name + ')', Int32Type.instance, context);
                return options -> ofLength(path, operator, length.write(options), relation);
            case GEO:
                return prepareGeo(relation, path, name, context);
            default:
        }

        switch (operator)
        {
            case IS_NULL:
                return options -> SearchWriter.isNull(path);
            case IS_NOT:
                return options -> SearchWriter.isNotNull(path);
            case IN:
            case NOT_IN:
                return prepareIn(relation, path, name, context);
            case EQ:
            case NEQ:
                if (relation.getValue() == Constants.NULL_LITERAL)
                    return options -> operator == Operator.EQ ? SearchWriter.condition(path, "$null", "true") : SearchWriter.isNotNull(path);
                DocumentValue wanted = DocumentValue.of(relation.getValue(), name, context);
                return options -> {
                    String equal = SearchWriter.condition(path, "$eq", wanted.write(options));
                    return operator == Operator.EQ ? equal : otherValue(path, equal);
                };
            case LT:
            case LTE:
            case GT:
            case GTE:
                DocumentValue bound = DocumentValue.of(relation.getValue(), name, context);
                return options -> SearchWriter.condition(path, '$' + operator.name().toLowerCase(), ordered(bound.write(options), relation));
            case CONTAINS:
            case NOT_CONTAINS:
                DocumentValue element = DocumentValue.of(relation.getValue(), name, context);
                return options -> {
                    String contains = SearchWriter.condition(path, "$elemMatch", SearchWriter.object("$eq", element.write(options)));
                    return operator == Operator.CONTAINS ? contains : SearchWriter.not(contains);
                };
            case CONTAINS_LT:
            case CONTAINS_LTE:
            case CONTAINS_GT:
            case CONTAINS_GTE:
                DocumentValue boundOfElement = DocumentValue.of(relation.getValue(), name, context);
                String range = '$' + operator.elementOperator().name().toLowerCase();
                return options -> SearchWriter.condition(path, "$elemMatch", SearchWriter.object(range, ordered(boundOfElement.write(options), relation)));
            default:
                return prepareText(relation, path, paths, name, context);
        }
    }

    /**
     * Rows without a value aren't different from one.
     */
    private static String otherValue(String path, String equal)
    {
        return SearchWriter.and(List.of(SearchWriter.not(equal), SearchWriter.isNotNull(path)));
    }

    private static String ordered(String value, PathRelation relation)
    {
        checkFalse(value.equals("null") || value.startsWith("[") || value.startsWith("{") && !value.startsWith("{\"$"), "Invalid value for %s: only a value that has an order can be compared this way", relation);
        return value;
    }

    private static String ofLength(String path, Operator operator, String length, PathRelation relation)
    {
        // no array is shorter
        boolean isNegative = length.startsWith("-");
        String wanted = isNegative ? "0" : length;
        switch (operator)
        {
            case EQ:
                return isNegative ? SearchWriter.condition(path, "$size", SearchWriter.object("$lt", "0")) : SearchWriter.condition(path, "$size", length);
            case NEQ:
                String isArray = SearchWriter.condition(path, "$size", SearchWriter.object("$gte", "0"));
                return isNegative ? isArray : SearchWriter.and(List.of(isArray, SearchWriter.not(SearchWriter.condition(path, "$size", length))));
            case LT:
            case LTE:
                return SearchWriter.condition(path, "$size", SearchWriter.object(isNegative || operator == Operator.LT ? "$lt" : "$lte", wanted));
            case GT:
            case GTE:
                return SearchWriter.condition(path, "$size", SearchWriter.object(isNegative || operator == Operator.GTE ? "$gte" : "$gt", wanted));
            default:
                throw new InvalidRequestException(String.format("Unsupported condition on a number of elements: %s", relation));
        }
    }

    private static Condition prepareIn(PathRelation relation, String path, String name, DocumentValue.Context context)
    {
        List<DocumentValue> values = null;
        DocumentValue list = null;
        if (relation.getInValues() == null)
        {
            AbstractType<?> type = relation.getValue().getExactTypeIfKnown(context.table.keyspace);
            checkTrue(type != null && type.unwrap() instanceof ListType, "The type of the values for %1$s is unknown, as a document can have any. Write it before the marker, as in %1$s IN (list<text>) ?", name);
            list = DocumentValue.ofType(relation.getValue(), name, type, context);
        }
        else
        {
            values = new ArrayList<>();
            for (Term.Raw value : relation.getInValues())
                values.add(DocumentValue.of(value, name, context));
        }
        List<DocumentValue> single = values;
        DocumentValue all = list;
        return options -> {
            List<String> wanted;
            if (all != null)
                wanted = all.writeElements(options);
            else
            {
                wanted = new ArrayList<>(single.size());
                for (DocumentValue value : single)
                    wanted.add(value.write(options));
            }
            checkFalse(wanted.contains("null"), "Invalid null in the list for %1$s. Use %1$s IS NULL, or = null for a null that is written in the document", name);
            String in = SearchWriter.condition(path, "$in", SearchWriter.list(wanted));
            return relation.operator() == Operator.IN ? in : otherValue(path, in);
        };
    }

    private static Condition prepareGeo(PathRelation relation, String path, String name, DocumentValue.Context context)
    {
        GeoRestriction.Kind kind = relation.geo;
        if (kind == GeoRestriction.Kind.DISTANCE_LT || kind == GeoRestriction.Kind.DISTANCE_LTE)
        {
            Operator operator = relation.operator();
            checkTrue(operator == Operator.LT || operator == Operator.LTE,
                      "%s cannot be used with the %s function", operator, GeoPredicate.GEO_DISTANCE);
        }
        List<Term.Raw> raw = relation.getInValues();
        List<Term> terms = new ArrayList<>(raw.size());
        for (int i = 0; i < raw.size(); i++)
            terms.add(context.prepare(raw.get(i), kind.argumentName(i), kind.argumentType(i)));
        return options -> SearchWriter.condition(path, "$geoWithin", geoArea(kind, terms, name, options));
    }

    private static String geoArea(GeoRestriction.Kind kind, List<Term> terms, String name, QueryOptions options)
    {
        List<ByteBuffer> values = new ArrayList<>(terms.size());
        for (int i = 0; i < terms.size(); i++)
        {
            ByteBuffer value = terms.get(i).bindAndGet(options);
            if (value == null || value == ByteBufferUtil.UNSET_BYTE_BUFFER || !value.hasRemaining())
                throw invalidRequest("Invalid %s value for the %s of %s on %s",
                                     value == null ? "null" : value == ByteBufferUtil.UNSET_BYTE_BUFFER ? "unset" : "empty",
                                     kind.argumentName(i), kind.function, name);
            values.add(value);
        }
        switch (kind)
        {
            case DISTANCE_LT:
            case DISTANCE_LTE:
                return circle(values.get(0), values.get(1), kind == GeoRestriction.Kind.DISTANCE_LTE, name);
            case WITHIN_BOX:
                return box(values.get(0), values.get(1), name);
            case WITHIN_POLYGON:
                return polygon(values.get(0), name);
            default:
                throw new AssertionError(kind);
        }
    }

    private static String circle(ByteBuffer center, ByteBuffer radius, boolean inclusive, String name)
    {
        double[] coordinates = coordinates(center, GeoPredicate.GEO_DISTANCE, name);
        double meters = DoubleType.instance.compose(radius);
        checkTrue(meters >= 0 && Double.isFinite(meters),
                  "The radius of %s on %s must be a finite number that isn't negative, got %s",
                  GeoPredicate.GEO_DISTANCE, name, meters);
        return SearchWriter.object("circle", SearchWriter.object("center", point(coordinates[0], coordinates[1]),
                                                                 "radius", Double.toString(meters == 0 ? 0 : meters),
                                                                 "excludesEdge", inclusive ? null : "true"));
    }

    private static String box(ByteBuffer southwest, ByteBuffer northeast, String name)
    {
        double[] sw = coordinates(southwest, GeoPredicate.GEO_WITHIN_BOX, name);
        double[] ne = coordinates(northeast, GeoPredicate.GEO_WITHIN_BOX, name);
        if (sw[1] > ne[1])
            throw invalidRequest("The first corner of %s on %s must be the southwest one and the second one the northeast one, got latitudes %s and %s",
                                 GeoPredicate.GEO_WITHIN_BOX, name, sw[1], ne[1]);
        return SearchWriter.object("box", SearchWriter.object("southwest", point(sw[0], sw[1]),
                                                              "northeast", point(ne[0], ne[1])));
    }

    private static String polygon(ByteBuffer value, String name)
    {
        int maxBytes = CassandraRelevantProperties.SAI_GEO_MAX_POLYGON_BYTES.getInt();
        if (value.remaining() > maxBytes)
            throw invalidRequest("The polygon of %s on %s is too large (%d bytes, the maximum is %d)",
                                 GeoPredicate.GEO_WITHIN, name, value.remaining(), maxBytes);
        GeoShape rings;
        try
        {
            rings = GeoShape.parsePolygon(value);
        }
        catch (MarshalException e)
        {
            throw invalidRequest("Invalid polygon of %s on %s: %s", GeoPredicate.GEO_WITHIN, name, e.getMessage());
        }
        checkFalse(rings.isEmpty(), "The polygon of %s on %s must not be empty", GeoPredicate.GEO_WITHIN, name);
        checkTrue(rings.isValid(), "The polygon of %s on %s must have longitudes between -180 and 180 degrees and latitudes between -90 and 90",
                  GeoPredicate.GEO_WITHIN, name);
        checkFalse(rings.hasEdgeOverHalfTheEarth(),
                   "The polygon of %s on %s has an edge that spans more than 180 degrees of longitude. For an area " +
                   "across the date line use two polygons, one on each side, with OR. For a wider area add a point in the middle of the edge",
                   GeoPredicate.GEO_WITHIN, name);
        return SearchWriter.object("polygon", SearchWriter.object(PointArea.TYPE, "\"Polygon\"",
                                                                  PointArea.COORDINATES, rings.geoJsonCoordinates()));
    }

    private static double[] coordinates(ByteBuffer point, String function, String name)
    {
        double longitude;
        double latitude;
        try
        {
            longitude = GeoUtils.longitude(point);
            latitude = GeoUtils.latitude(point);
        }
        catch (MarshalException e)
        {
            throw invalidRequest("Invalid point of %s on %s: %s", function, name, e.getMessage());
        }
        if (!GeoUtils.isValid(longitude, latitude))
            throw invalidRequest("The points of %s on %s must have a longitude between -180 and 180 degrees and a latitude between -90 and 90, got longitude %s and latitude %s",
                                 function, name, longitude, latitude);
        return new double[]{ longitude, latitude };
    }

    private static String point(double longitude, double latitude)
    {
        return SearchWriter.object(PointArea.LATITUDE, Double.toString(latitude),
                                   PointArea.LONGITUDE, Double.toString(longitude));
    }

    private static Condition prepareText(PathRelation relation, String path, List<String> paths, String name, DocumentValue.Context context)
    {
        Operator operator = relation.operator();
        Term text = context.prepare(relation.getValue(), name, UTF8Type.instance);
        boolean isFuzzy = operator == Operator.FUZZY || operator == Operator.TOKEN_FUZZY;
        Term modifier = relation.modifier == null ? null : context.prepare(relation.modifier, name, isFuzzy ? Int32Type.instance : UTF8Type.instance);
        return options -> {
            String wanted = text(text, name, options);
            String escapeText = modifier == null || isFuzzy ? null : text(modifier, name, options);
            String escape = escapeText == null ? null : SearchWriter.string(escapeText);
            String edits = modifier == null || !isFuzzy ? null : Integer.toString(Int32Type.instance.compose(bound(modifier, name, options)));
            switch (operator)
            {
                case ANALYZER_MATCHES:
                    return words(paths, wanted);
                case LIKE:
                    // an escape that isn't one character is refused with the pattern
                    boolean isEscapeValid = escapeText == null || escapeText.codePointCount(0, escapeText.length()) == 1;
                    if (wanted.isEmpty() && isEscapeValid)
                        return SearchWriter.condition(path, "$eq", "\"\"");
                    if (CharMatcher.is('%').matchesAllOf(wanted) && isEscapeValid && !"%".equals(escapeText))
                        return SearchWriter.condition(path, "$regexp", "\".*\"");
                    return SearchWriter.object(path, SearchWriter.object("$like", SearchWriter.string(wanted), "$escape", escape));
                case REGEX:
                    return SearchWriter.condition(path, "$regexp", SearchWriter.string(wanted));
                case FUZZY:
                    return SearchWriter.condition(path, "$fuzzy", SearchWriter.object("near", SearchWriter.string(wanted), "maxEdits", edits));
                case TOKEN_LIKE:
                    return SearchWriter.condition(SearchWriter.textPaths(paths), "$match", SearchWriter.object("like", SearchWriter.string(wanted), "escape", escape));
                case TOKEN_REGEX:
                    return SearchWriter.condition(SearchWriter.textPaths(paths), "$match", SearchWriter.object("regex", SearchWriter.string(wanted)));
                case TOKEN_FUZZY:
                    return SearchWriter.condition(SearchWriter.textPaths(paths), "$match", SearchWriter.object("near", SearchWriter.string(wanted), "maxEdits", edits));
                default:
                    throw new InvalidRequestException("Unsupported condition on a document path: " + relation);
            }
        };
    }

    private static String words(List<String> paths, String text)
    {
        String textPaths = SearchWriter.textPaths(paths);
        Matcher phrase = PHRASE.matcher(text);
        if (!phrase.matches())
            return SearchWriter.condition(textPaths, "$match", SearchWriter.string(text));
        return SearchWriter.condition(textPaths, "$phrase", SearchWriter.object("query", SearchWriter.string(phrase.group(1)), "slop", phrase.group(2) == null ? null : Integer.valueOf(phrase.group(2)).toString()));
    }

    private static ByteBuffer bound(Term term, String name, QueryOptions options)
    {
        ByteBuffer value = term.bindAndGet(options);
        checkFalse(value == null, "Invalid null value for %s", name);
        checkFalse(value == ByteBufferUtil.UNSET_BYTE_BUFFER, "Invalid unset value for %s", name);
        return value;
    }

    private static String text(Term term, String name, QueryOptions options)
    {
        return UTF8Type.instance.compose(bound(term, name, options));
    }

    /**
     * @return whether the order is the score of words
     */
    boolean isRanked()
    {
        return !orderings.isEmpty() && orderings.get(0).expression() instanceof Ordering.Raw.DocumentWords;
    }

    private Order prepareOrder(DocumentValue.Context context)
    {
        for (Ordering.Raw ordering : orderings)
        {
            if (!(ordering.expression() instanceof Ordering.Raw.DocumentWords))
                continue;
            checkTrue(orderings.size() == 1, "ORDER BY .. BM25 OF can't have another order beside it");
            checkFalse(ordering.isDescending(), "ORDER BY .. BM25 OF has the best rows first, without ASC or DESC");
            return prepareRank((Ordering.Raw.DocumentWords) ordering.expression(), context);
        }
        String sort = sort(context.table);
        return (options, bm25Options) -> sort;
    }

    private static Order prepareRank(Ordering.Raw.DocumentWords words, DocumentValue.Context context)
    {
        List<String> paths = paths(words.paths);
        // refuses the ones that a list can't have
        SearchWriter.textPaths(paths);
        List<Term> weights = new ArrayList<>(paths.size());
        for (int i = 0; i < paths.size(); i++)
        {
            checkFalse(paths.subList(0, i).contains(paths.get(i)), "ORDER BY .. BM25 OF has %s twice", words.paths.get(i));
            weights.add(words.weights.get(i) == null ? null : context.prepare(words.weights.get(i), "the weight of " + words.paths.get(i), FloatType.instance));
        }
        Term query = context.prepare(words.query, "BM25 OF", UTF8Type.instance);
        return (options, bm25Options) -> {
            String[] weightOf = new String[2 * paths.size()];
            for (int i = 0; i < paths.size(); i++)
            {
                weightOf[2 * i] = paths.get(i);
                float weight = weights.get(i) == null ? 1 : FloatType.instance.compose(bound(weights.get(i), "the weight of " + words.paths.get(i), options));
                checkTrue(Float.isFinite(weight), "Invalid weight %s of %s", weight, words.paths.get(i));
                weightOf[2 * i + 1] = Float.toString(weight);
            }
            return SearchWriter.object("$search", rank(SearchWriter.string(text(query, "BM25 OF", options)), SearchWriter.object(weightOf), bm25Options));
        };
    }

    private static String rank(String query, String paths, BM25Options options)
    {
        int minimum = options.minimum();
        String fuzzy = null;
        if (options.hasFuzziness())
            fuzzy = SearchWriter.object("maxEdits", Integer.toString(options.fuzzinessEdits()),
                                        "prefixLength", Integer.toString(options.prefixLength()),
                                        "exactEdits", options.isFuzzyAuto() ? null : "true");
        return SearchWriter.object("query", query,
                                   "path", paths,
                                   "matchCriteria", minimum == 0 ? "\"all\"" : minimum == 1 ? "\"any\"" : null,
                                   "minimumShouldMatch", minimum == 0 || minimum == 1 ? null : minimum > 0 ? Integer.toString(minimum) : "\"" + -minimum + "%\"",
                                   "fuzzy", fuzzy,
                                   "prefix", options.isPrefix() ? "true" : null,
                                   "maxExpansions", options.maxExpansions() == null ? null : options.maxExpansions().toString(),
                                   "type", options.hasExplicitType() ? SearchWriter.string(options.type().cqlName) : null,
                                   "tie_breaker", options.hasTieBreaker() ? Float.toString(options.tieBreaker()) : null);
    }

    private String sort(TableMetadata table)
    {
        String[] fields = new String[2 * orderings.size()];
        for (int i = 0; i < orderings.size(); i++)
        {
            Ordering.Raw ordering = orderings.get(i);
            if (ordering.expression() instanceof Ordering.Raw.DocumentField)
            {
                Ordering.Raw.DocumentField field = (Ordering.Raw.DocumentField) ordering.expression();
                field.path.checkCanOrder();
                fields[2 * i] = SearchWriter.path(field.path.names());
                fields[2 * i + 1] = SearchWriter.order(ordering.isDescending(), field.nulls != Ordering.NullPlacement.FIRST);
                continue;
            }
            Ordering.Raw.SingleColumn single = (Ordering.Raw.SingleColumn) ordering.expression();
            ColumnMetadata column = table.getExistingColumn(single.column());
            checkTrue(column.isPrimaryKeyColumn(), "ORDER BY %s can't be combined with a condition or an order on a document. Order by paths of the document and by columns of the primary key", column.name);
            checkTrue(single.isPlain(), "ORDER BY %s can only be ASC or DESC beside a condition or an order on a document", column.name);
            fields[2 * i] = "$key." + EscapedPaths.escape(column.name.toString());
            fields[2 * i + 1] = ordering.isDescending() ? "-1" : "1";
        }
        for (int i = 0; i < fields.length; i += 2)
        {
            for (int j = 0; j < i; j += 2)
                checkFalse(fields[i].equals(fields[j]), "ORDER BY has %s twice", fields[i]);
        }
        return SearchWriter.object(fields);
    }

    @Override
    public void addToRowFilter(RowFilter.Builder filter, TableMetadata table, QueryOptions options)
    {
        IndexMetadata index = table.indexes.get(targetIndex.getName()).orElseThrow(() -> IndexRestrictions.indexNotFound(targetIndex, table));
        List<String> written = writeAll(prepared, options);
        String sort = order == null ? null : order.write(options, filter.bm25OptionsOfDocuments());
        if (expression == null)
            addTranslated(filter, table, index, SearchWriter.expression(written.isEmpty() ? null : SearchWriter.and(written), sort));
        else
        {
            ByteBuffer value = expression.bindAndGet(options);
            AbstractJsonIndex target = (AbstractJsonIndex) IndexRegistry.obtain(table).getIndex(index);
            if (!addSearch(filter, table, target, value, written, conditionCount, sort))
                filter.addCustomIndexExpression(table, index, join(table, target, value, written, sort));
        }
    }

    /**
     * @param value of {@code expr()}
     */
    private ByteBuffer join(TableMetadata table, AbstractJsonIndex target, @Nullable ByteBuffer value, List<String> written, @Nullable String sort)
    {
        checkFalse(value == null, "Invalid null value for custom index expression");
        checkFalse(value == ByteBufferUtil.UNSET_BYTE_BUFFER, "Invalid unset value for custom index expression");
        // refuses what is wrong in it with its own places, before it is a part of another one
        JsonExpression parsed = target.customExpressionFor(table, value);
        checkFalse(parsed.query().sort() != null && sort != null, JsonExpression.TWO_ORDERS);

        ObjectValue root;
        try
        {
            root = DocumentParser.parseExpression(value, MAX_NUMBER_LENGTH).root();
        }
        catch (InvalidJsonException e)
        {
            throw new InvalidRequestException(e.getMessage());
        }
        List<String> all = new ArrayList<>(written);
        String[] members = new String[2 * root.size() + 4];
        for (int i = 0; i < root.size(); i++)
        {
            String member = SearchWriter.value(root.value(i));
            if (root.name(i).equals("filter"))
                all.add(member);
            // an empty one is no order
            else if (sort == null || !root.name(i).equals("sort"))
            {
                members[2 * i] = root.name(i);
                members[2 * i + 1] = member;
            }
        }
        members[members.length - 4] = "filter";
        members[members.length - 3] = all.isEmpty() ? null : SearchWriter.and(all);
        members[members.length - 2] = "sort";
        members[members.length - 1] = sort;
        return ByteBufferUtil.bytes(SearchWriter.object(members));
    }

    @Override
    public void addFunctionsTo(List<Function> functions)
    {
        functions.addAll(this.functions);
    }

    @Override
    public String toCQLString()
    {
        List<Object> all = new ArrayList<>(conditions);
        if (valueRaw != null)
            all.add(super.toCQLString());
        return Joiner.on(" AND ").join(all);
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof DocumentSearch && internal == ((DocumentSearch) other).internal && targetIndex.equals(((DocumentSearch) other).targetIndex) && toCQLString().equals(((DocumentSearch) other).toCQLString())
               && orderings.equals(((DocumentSearch) other).orderings);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(targetIndex, toCQLString(), internal);
    }
}
