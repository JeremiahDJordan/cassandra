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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.DataStaxFeatureSupport;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.matcher.MatchedDocument;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.PathLookup;
import org.apache.cassandra.index.json.model.TypedValueEncoder;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.InvalidExpressionException;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextScorer;
import org.apache.cassandra.index.json.vector.VectorColumn;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteArrayUtil;

/**
 * The expression of a query on a JSON index. It decides on the rows that the index finds, and on the coordinator on the
 * reconciled ones.
 */
public final class JsonExpression extends RowFilter.CustomExpression
{
    static final String TWO_ORDERS = "The query has two orders: \"sort\" in the expression, and ORDER BY";

    private static final class Parsed
    {
        private final IdConditions conditions;
        private final JsonMatcher matcher;
        private final double vectorSquares;
        /** Of a sort by a path. */
        @Nullable
        private final PathLookup sortPath;
        /** Of the vectors in an ORDER BY of the statement, {@code null} for any other expression. */
        @Nullable
        private final String orderedColumn;
        @Nullable
        private volatile byte[] filterKey;

        private Parsed(IdConditions conditions, TextPaths textPaths, @Nullable String orderedColumn)
        {
            this.conditions = conditions;
            this.orderedColumn = orderedColumn;
            this.matcher = new JsonMatcher(conditions, textPaths.forQuery(conditions.expression()));
            SortOrder sort = conditions.expression().sort();
            this.vectorSquares = sort == null || sort.vector() == null ? 0 : VectorColumn.squares(sort.vector());
            this.sortPath = sort == null || !sort.isByPath() ? null : new PathLookup(EscapedPaths.split(sort.path()));
        }

        private ByteBuffer filterKey()
        {
            byte[] key = filterKey;
            if (key == null)
            {
                ObjectValue raw = conditions.expression().rawFilter();
                key = raw == null ? ByteArrayUtil.EMPTY_BYTE_ARRAY : TypedValueEncoder.containerHash(raw);
                filterKey = key;
            }
            return ByteBuffer.wrap(key);
        }
    }

    /** The coordinator checks a reconciled row both when counting it and when returning it. */
    private static final class Match
    {
        private final DecoratedKey key;
        private final Cell<?> document;
        private final boolean matches;

        private Match(DecoratedKey key, Cell<?> document, boolean matches)
        {
            this.key = key;
            this.document = document;
            this.matches = matches;
        }
    }

    private final TableMetadata table;
    private final ColumnMetadata column;
    @Nullable
    private final IdType idType;
    private final TextPaths textPaths;
    /** Of the index, which may get the column later. The name is that of the ORDER BY, or {@code null}. */
    private final Function<String, VectorColumn> vectorColumn;
    @Nullable
    private final RankedText rankedText;
    @Nullable
    private final TextScorer scorer;
    /** {@code null} until it is needed: a replica makes the expression while it reads the message. */
    @Nullable
    private volatile Parsed parsed;
    @Nullable
    private volatile Match lastMatch;
    private boolean isScoreSelected;

    /**
     * @param idType of the partition key, {@code null} when it has several columns
     * @param textPaths of the index
     */
    JsonExpression(TableMetadata table, IndexMetadata index, ByteBuffer value, ColumnMetadata column, @Nullable IdType idType, TextPaths textPaths,
                   Function<String, VectorColumn> vectorColumn)
    {
        super(table, index, value);
        this.table = table;
        this.column = column;
        this.idType = idType;
        this.textPaths = textPaths;
        this.vectorColumn = vectorColumn;
        this.rankedText = null;
        this.scorer = null;
    }

    private JsonExpression(JsonExpression other, Parsed parsed, @Nullable RankedText rankedText)
    {
        super(other.table, other.getTargetIndex(), other.getValue());
        this.table = other.table;
        this.column = other.column;
        this.idType = other.idType;
        this.textPaths = other.textPaths;
        this.vectorColumn = other.vectorColumn;
        this.parsed = parsed;
        this.rankedText = rankedText;
        this.scorer = rankedText == null ? null : new TextScorer(rankedText);
        this.isScoreSelected = other.isScoreSelected;
    }

    /**
     * @param rankedText the weights of the words that a sort by score searches for, from the coordinator of the query
     * @return this expression with the scores of the documents
     * @throws InvalidRequestException if they are not weights of this search
     */
    public JsonExpression withRankedText(RankedText rankedText)
    {
        TextQuery search = query().sort() == null ? null : query().sort().search();
        if (search == null || !rankedText.isOf(search))
            throw new InvalidRequestException("The weights of the words are not those of this search");
        return new JsonExpression(this, parsed(), rankedText);
    }

    /**
     * @return the weights of the words of a sort by score, {@code null} for any other expression and until they are known
     */
    @Nullable
    public RankedText rankedText()
    {
        return rankedText;
    }

    /**
     * @return the paths of a search of this expression, with commas between them
     */
    public String textPaths(TextQuery search)
    {
        Set<String> paths = new LinkedHashSet<>();
        for (int i = 0; i < search.pathCount(); i++)
            paths.add(textPaths.path(search.path(i)));
        return String.join(", ", paths);
    }

    private Parsed parsed()
    {
        Parsed current = parsed;
        if (current != null)
            return current;
        try
        {
            OrderedValue ordered = OrderedValue.isOrdered(getValue()) ? OrderedValue.deserialize(getValue()) : null;
            QueryExpression query = QueryExpressionParser.parseStatement(ordered == null ? getValue() : ordered.text, AbstractJsonIndex.LIMITS.maxNumberLength, textPaths);
            if (ordered != null)
            {
                if (query.sort() != null)
                    throw new InvalidRequestException(TWO_ORDERS);
                query = query.withSort(ordered.order);
            }
            current = new Parsed(new IdConditions(query, idType), textPaths, ordered == null ? null : ordered.column);
        }
        catch (InvalidExpressionException e)
        {
            throw new InvalidRequestException(e.getMessage());
        }
        parsed = current;
        return current;
    }

    /**
     * @throws InvalidRequestException when the text is not a valid expression
     */
    public QueryExpression query()
    {
        return conditions().expression();
    }

    /**
     * @return the query with its conditions on the partition key
     * @throws InvalidRequestException when the text is not a valid expression
     */
    public IdConditions conditions()
    {
        return parsed().conditions;
    }

    @Override
    protected void validateForPeers(String keyspace, ConsistencyLevel consistency)
    {
        Set<InetAddressAndPort> nodes = DataStaxFeatureSupport.nodesWithoutJsonIndexForRead(keyspace, consistency);
        if (!nodes.isEmpty())
            throw new InvalidRequestException("Cannot search a JSON index while the query can contact nodes on a messaging version without them: nodes " + nodes + " don't support it");
    }

    @Override
    protected String serializationError(int version)
    {
        return MessagingService.supportsJsonIndex(version) ? null : "a JSON index needs DS 24";
    }

    @Override
    public boolean restricts(ColumnMetadata column)
    {
        if (column.isPartitionKey())
            return query().usesId();
        SortOrder sort = query().sort();
        return sort != null && sort.vector() != null && column.name.equals(orderColumn().name);
    }

    @Override
    public boolean isOrdered()
    {
        return query().sort() != null;
    }

    @Override
    public void validateForFacets()
    {
        SortOrder sort = query().sort();
        if (sort != null && sort.search() != null)
            throw new InvalidRequestException("FACET BY is not supported with a JSON sort by text score");
    }

    @Override
    protected JsonExpression forFacets()
    {
        if (!isOrdered())
            return this;
        ByteBuffer filter = DocumentParser.filterOfExpression(getValue());
        return new JsonExpression(table, getTargetIndex(), filter, column, idType, textPaths, vectorColumn);
    }

    @Override
    @Nullable
    public ColumnMetadata selectScore()
    {
        SortOrder sort = query().sort();
        if (sort == null || sort.isByPath())
            return null;
        isScoreSelected = true;
        return sort.vector() == null ? column : orderColumn();
    }

    /**
     * @return whether the coordinator adds the score to the rows
     */
    public boolean isScoreSelected()
    {
        return isScoreSelected;
    }

    /**
     * @return the column in the ORDER BY of the statement, or the one that {@code $vector} means
     * @throws InvalidRequestException if the table has no such column, or several
     */
    ColumnMetadata orderColumn()
    {
        String name = parsed().orderedColumn;
        return VectorColumn.target(table, name != null ? name : getTargetIndex().options.get(AbstractJsonIndex.VECTOR_COLUMN_OPTION));
    }

    @Override
    protected void addOrdering(RowFilter.Builder filter)
    {
        SortOrder sort = query().sort();
        if (sort == null || sort.vector() == null || !CassandraRelevantProperties.JSON_INDEX_VECTORS_BY_SAI.getBoolean())
            return;
        ColumnMetadata vectors = orderColumn();
        if (vectorColumn.apply(parsed().orderedColumn) == null)
            throw new InvalidRequestException(AbstractJsonIndex.needsVectorIndex("A sort by $vector", vectors));
        ANNOptions options = sort.candidates() == 0 ? ANNOptions.NONE : ANNOptions.create(sort.candidates(), null);
        filter.addANNExpression(vectors, ((VectorType<?>) vectors.type).decomposeAsFloat(sort.vector()), options);
    }

    @Override
    public ANNOptions annOptions()
    {
        if (!OrderedValue.isOrdered(getValue()))
            return ANNOptions.NONE;
        int candidates = OrderedValue.deserialize(getValue()).order.candidates();
        return ANNOptions.create(candidates == 0 ? null : candidates, null);
    }

    @Override
    public String toCQLString(Redaction redaction)
    {
        if (!OrderedValue.isOrdered(getValue()))
            return super.toCQLString(redaction);
        return String.format("expr(%s, ?) ORDER BY %s ANN OF ?", ColumnIdentifier.maybeQuote(getTargetIndex().name), ColumnIdentifier.maybeQuote(OrderedValue.deserialize(getValue()).column));
    }

    /**
     * @return whether the statement has an ORDER BY with the vector, and not the text of the expression
     */
    boolean isOrderedByStatement()
    {
        return OrderedValue.isOrdered(getValue());
    }

    /**
     * @return bytes that expressions with the same filter have, whatever their order is
     */
    public ByteBuffer filterKey()
    {
        // a string and an id with the same text have the same hash, but aren't the same key of a row
        if (query().usesId())
            return getValue();
        return parsed().filterKey();
    }

    /**
     * An index doesn't know the keys, so conditions on them don't make its answer smaller. The rows of the filter are those of the returned expression, and
     * those of the named keys that match this one.
     *
     * @param named gets the serialized keys that the filter names
     * @return the expression without the conditions that name them, only for {@link AbstractJsonIndex#filteredKeys}, or this when there are none
     */
    public JsonExpression withoutNamedKeys(Set<ByteBuffer> named)
    {
        IdConditions rest = conditions().withoutNamedKeys(named);
        return rest == conditions() ? this : new JsonExpression(this, new Parsed(rest, textPaths, parsed().orderedColumn), rankedText);
    }

    /**
     * @return the expression with a filter that keeps every document
     */
    public JsonExpression withoutFilter()
    {
        return new JsonExpression(this, new Parsed(conditions().withoutFilter(), textPaths, parsed().orderedColumn), rankedText);
    }

    @Override
    public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
    {
        return isSatisfiedBy(partitionKey, row, nowInSec, null);
    }

    public boolean isSatisfiedBy(DecoratedKey partitionKey, Row row, long nowInSec, @Nullable Predicate<Cell<?>> indexed)
    {
        Cell<?> document = row.getCell(column);
        if (document == null || !document.isLive(nowInSec))
            return false;

        // The matcher sees only the partition key and the live cell. The cell can wrap its value in a new buffer on each call.
        Match last = lastMatch;
        if (last != null && last.key == partitionKey && last.document == document)
            return last.matches;

        boolean matches = indexed != null && indexed.test(document) || parsed().matcher.matches(partitionKey.getKey(), document.buffer());
        lastMatch = new Match(partitionKey, document, matches);
        return matches;
    }

    /**
     * @param ranges sorted and without overlaps
     * @return the ascending keys in the ranges of the only rows that the filter can accept, or {@code null} if it doesn't name them
     */
    @Nullable
    public List<RowKey> namedKeys(IPartitioner partitioner, List<AbstractBounds<PartitionPosition>> ranges)
    {
        Set<ByteBuffer> ids = conditions().restriction();
        if (ids == null)
            return null;
        List<RowKey> keys = new ArrayList<>(ids.size());
        for (ByteBuffer id : ids)
        {
            DecoratedKey key = partitioner.decorateKey(id.duplicate());
            if (RowKey.rangeOf(ranges, key) >= 0 && mayMatch(key))
                keys.add(RowKey.of(key));
        }
        Collections.sort(keys);
        return keys;
    }

    /**
     * @return false when the conditions on the key exclude the row, whatever its document is
     */
    public boolean mayMatch(DecoratedKey partitionKey)
    {
        return parsed().matcher.mayMatch(partitionKey.getKey());
    }

    public boolean matches(SortedEntries.Entry entry, Row row, long nowInSec)
    {
        Cell<?> document = row.getCell(column);
        return document != null && document.isLive(nowInSec) && entry.matches(document);
    }

    /**
     * @return where a row is in the order of a sorted query, {@code null} if it is not in the answer
     */
    @Nullable
    public SortedPlace place(RowKey key, Row row, long nowInSec)
    {
        return place(key, row, nowInSec, steps -> {});
    }

    /**
     * @param work gets the steps for the words of the document
     */
    @Nullable
    public SortedPlace place(RowKey key, Row row, long nowInSec, SearchLimit work)
    {
        Cell<?> cell = row.getCell(column);
        MatchedDocument document = cell == null || !cell.isLive(nowInSec) ? null : parsed().matcher.parse(cell.buffer());
        if (document == null)
            return null;
        byte[] sortKey = parsed().matcher.matchesParsed(key.partitionKey.getKey(), document) ? sortKey(document, row, nowInSec) : null;
        work.spend(SearchSteps.wordsRead(document.analyzedWords()));
        return sortKey == null ? null : new SortedPlace(sortKey, key);
    }

    @Nullable
    private byte[] sortKey(MatchedDocument document, Row row, long nowInSec)
    {
        float[] vector = query().sort().vector();
        if (vector == null)
            return sortKey(document);
        Float score = vectors().score(row, vector, parsed().vectorSquares, nowInSec);
        return score == null ? null : SortedPlace.scoreKey(score);
    }

    /**
     * @return the column whose vectors are compared for the order
     */
    public ColumnMetadata vectorColumn()
    {
        return vectors().column;
    }

    VectorColumn vectors()
    {
        return vectorColumn.apply(parsed().orderedColumn);
    }

    /**
     * @param row of which only the vector was read
     * @return where the row is in the order by the similarity to a vector if its document matches, {@code null} if it has no vector
     */
    @Nullable
    public SortedPlace placeOfVector(RowKey key, Row row, long nowInSec)
    {
        Float score = vectors().score(row, query().sort().vector(), parsed().vectorSquares, nowInSec);
        return score == null ? null : new SortedPlace(SortedPlace.scoreKey(score), key);
    }

    /**
     * @return where the document is in the order of a sorted query, whether it matches the filter or not, {@code null} if the
     * text isn't valid or isn't found by the search that gives the order
     */
    @Nullable
    public byte[] sortKey(ByteBuffer text)
    {
        MatchedDocument document = parsed().matcher.parse(text);
        return document == null ? null : sortKey(document);
    }

    @Nullable
    private byte[] sortKey(MatchedDocument document)
    {
        if (parsed().sortPath != null)
            return Encodings.sortKey(parsed().sortPath.find(document.root()), AbstractJsonIndex.SORT_KEY_BYTES);
        if (scorer == null)
            throw new IllegalStateException("The words of the search have no weights yet");
        float score = scorer.score(document.text());
        return Float.isNaN(score) ? null : SortedPlace.scoreKey(score);
    }
}
