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
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.google.common.primitives.Bytes;
import com.google.common.primitives.Ints;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.DataStaxFeatureSupport;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.matcher.MatchedDocument;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.PathLookup;
import org.apache.cassandra.index.json.model.TypedValueEncoder;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.InvalidExpressionException;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.query.SearchWriter;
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
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The expression of a query on a JSON index. It decides on the rows that the index finds, and on the coordinator on the
 * reconciled ones.
 */
public final class JsonExpression extends RowFilter.CustomExpression
{
    public static final String TWO_ORDERS = "The query has two orders: \"sort\" in the expression, and ORDER BY";

    private static final class Parsed
    {
        private final IdConditions conditions;
        private final JsonMatcher matcher;
        /** Of a sort by a path. */
        @Nullable
        private final PathLookup[] sortPaths;
        @Nullable
        private final KeyColumns keyColumns;
        @Nullable
        private volatile byte[] filterKey;

        private Parsed(TableMetadata table, IdConditions conditions, TextPaths textPaths)
        {
            this.conditions = conditions;
            this.matcher = new JsonMatcher(conditions, textPaths.forQuery(conditions.expression()));
            SortOrder sort = conditions.expression().sort();
            keyColumns = KeyColumns.of(table, sort);
            if (sort == null || !sort.isByPath())
                sortPaths = null;
            else
            {
                sortPaths = new PathLookup[sort.fields().size()];
                for (int i = 0; i < sortPaths.length; i++)
                    if (sort.fields().get(i).keyColumn == null)
                        sortPaths[i] = new PathLookup(EscapedPaths.split(sort.fields().get(i).path));
            }
        }

        private ByteBuffer filterKey()
        {
            byte[] key = filterKey;
            if (key == null)
            {
                ObjectValue raw = conditions.expression().rawFilter();
                key = raw == null ? ByteArrayUtil.EMPTY_BYTE_ARRAY : TypedValueEncoder.containerHash(raw);
                SortOrder sort = conditions.expression().sort();
                // the filter that is left depends on the words of the order
                if (conditions.expression().hasRepeatedConditions() && sort != null && sort.search() != null)
                    key = Bytes.concat(key, FBUtilities.serialize(sort.search(), TextQuery.serializer, MessagingService.current_version));
                filterKey = key;
            }
            return ByteBuffer.wrap(key);
        }
    }

    /** The coordinator checks a reconciled row both when counting it and when returning it. */
    private static final class Match
    {
        private final DecoratedKey key;
        private final RowDocument document;
        private final boolean matches;

        private Match(DecoratedKey key, RowDocument document, boolean matches)
        {
            this.key = key;
            this.document = document;
            this.matches = matches;
        }
    }

    private final TableMetadata table;
    @Nullable
    private final ColumnMetadata column;
    private final DocumentSource documents;
    @Nullable
    private final IdType idType;
    private final TextPaths textPaths;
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
     * @param column of the documents, {@code null} if they are rows
     * @param documents of the index
     * @param idType of the partition key, {@code null} when it has several columns
     * @param textPaths of the index
     */
    JsonExpression(TableMetadata table, IndexMetadata index, ByteBuffer value, @Nullable ColumnMetadata column, DocumentSource documents, @Nullable IdType idType, TextPaths textPaths)
    {
        super(table, index, value);
        this.table = table;
        this.column = column;
        this.documents = documents;
        this.idType = idType;
        this.textPaths = textPaths;
        this.rankedText = null;
        this.scorer = null;
    }

    private JsonExpression(JsonExpression other, Parsed parsed, @Nullable RankedText rankedText)
    {
        super(other.table, other.getTargetIndex(), other.getValue());
        this.table = other.table;
        this.column = other.column;
        this.documents = other.documents;
        this.idType = other.idType;
        this.textPaths = other.textPaths;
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
        return new JsonExpression(this, parsed(), rankedText.withPhrases(search));
    }

    /**
     * @param ranked the search by score whose rows this expression finds too
     * @return this expression with the terms that the search knows in place of its patterns
     */
    public JsonExpression withFoundWords(RankedText ranked)
    {
        Filter filter = query().filter().withFoundWords(ranked);
        if (filter == query().filter())
            return this;
        try
        {
            return new JsonExpression(this, new Parsed(table, new IdConditions(query().withFilter(filter), idType), textPaths), rankedText);
        }
        catch (InvalidExpressionException e)
        {
            throw new InvalidRequestException(e.getMessage());
        }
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
        {
            String path = textPaths.path(search, i);
            if (path != null)
                paths.add(path);
        }
        return String.join(", ", paths);
    }

    private Parsed parsed()
    {
        Parsed current = parsed;
        if (current != null)
            return current;
        try
        {
            QueryExpression query = parse();
            current = new Parsed(table, new IdConditions(query, idType), textPaths);
        }
        catch (InvalidExpressionException e)
        {
            throw new InvalidRequestException(e.getMessage());
        }
        parsed = current;
        return current;
    }

    private QueryExpression parse() throws InvalidExpressionException
    {
        Map<String, AbstractType<?>> types = documents.types();
        if (types == null)
            return QueryExpressionParser.parseStatement(getValue(), AbstractJsonIndex.LIMITS.maxNumberLength, textPaths);
        String keyColumn = idType == null ? null : table.partitionKeyColumns().get(0).name.toString();
        return QueryExpressionParser.parseStatement(getValue(), AbstractJsonIndex.LIMITS.maxNumberLength, textPaths, types, keyColumn, idType);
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

    @Nullable
    public KeyColumns keyColumns()
    {
        return parsed().keyColumns;
    }

    public TableMetadata table()
    {
        return table;
    }

    public Comparator<SortedPlace> order()
    {
        KeyColumns keys = keyColumns();
        return keys == null ? SortedPlace.comparator(query().sort() != null && query().sort().isDescending()) : keys;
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
        return MessagingService.supportsDataStax23Features(version) ? null : "a JSON index needs DS 23";
    }

    @Override
    public boolean restricts(ColumnMetadata column)
    {
        if (column.isPartitionKey() && query().usesId())
            return true;
        if (documents.areMerged() && parsed().matcher.members().contains(column.name.toString()))
            return true;
        return isOrderedBy(column);
    }

    @Override
    public boolean isOrderedBy(ColumnMetadata other)
    {
        SortOrder sort = query().sort();
        if (sort == null)
            return false;
        if (sort.vector() != null)
            return other.name.equals(orderColumn().name);
        String name = other.name.toString();
        for (SortOrder.Field field : sort.fields())
        {
            if (field.keyColumn != null ? field.keyColumn.equals(name) : isIn(other, EscapedPaths.split(field.path)))
                return true;
        }
        if (sort.search() == null)
            return false;
        for (int i = 0; i < sort.search().pathCount(); i++)
        {
            for (List<String> place : textPaths.places(sort.search().path(i)))
            {
                if (isIn(other, place))
                    return true;
            }
        }
        return false;
    }

    /**
     * @return whether the values at the path are in the column
     */
    private boolean isIn(ColumnMetadata other, List<String> path)
    {
        return column == null ? path.get(0).equals(other.name.toString()) : other.name.equals(column.name);
    }

    @Override
    protected int numFilteredValues()
    {
        SortOrder sort = query().sort();
        return query().filter().valueCount() + (sort == null || sort.search() == null ? 0 : sort.search().wordCount());
    }

    @Override
    public String toCQLString(Redaction redaction)
    {
        return String.format("expr(%s, %s)", ColumnIdentifier.maybeQuote(getTargetIndex().name), query());
    }

    @Override
    public boolean isOrdered()
    {
        return query().sort() != null;
    }

    @Override
    public boolean isOrderedByValues()
    {
        return isOrdered() && query().sort().vector() == null;
    }

    @Override
    public boolean tracksTotal()
    {
        return query().tracksTotal();
    }

    @Override
    public boolean supportsSerialReads()
    {
        return !documents.areMerged();
    }

    @Override
    public void validateForFacets()
    {
        SortOrder sort = query().sort();
        if (sort != null && sort.search() != null)
            throw new InvalidRequestException("Facets are not supported with a JSON sort by text score");
    }

    @Override
    protected JsonExpression withoutOrder()
    {
        if (!isOrdered() && !tracksTotal())
            return this;
        ObjectValue raw = query().rawFilter();
        ByteBuffer filter = !isOrdered() || query().sort().search() == null ? SearchWriter.expression(raw == null ? null : SearchWriter.value(raw), null)
                                                                             : SearchWriter.withoutRank(getValue(), query().maxNumberLength());
        return new JsonExpression(table, getTargetIndex(), filter, column, documents, idType, textPaths);
    }

    @Override
    @Nullable
    public ColumnMetadata selectScore()
    {
        SortOrder sort = query().sort();
        if (sort == null || sort.isByPath())
            return null;
        if (sort.vector() != null)
            return orderColumn();
        isScoreSelected = true;
        if (column != null)
            return column;
        return table.getColumn(ColumnIdentifier.getInterned(EscapedPaths.split(textPaths.path(sort.search().path(0))).get(0), true));
    }

    /**
     * @return whether the coordinator adds the score to the rows
     */
    public boolean isScoreSelected()
    {
        return isScoreSelected;
    }

    /**
     * @return the column that {@code $vector} means
     * @throws InvalidRequestException if the table has no such column, or several
     */
    private ColumnMetadata orderColumn()
    {
        return VectorColumn.target(table, getTargetIndex().options.get(AbstractJsonIndex.VECTOR_COLUMN_OPTION));
    }

    @Override
    protected void addOrdering(RowFilter.Builder filter)
    {
        SortOrder sort = query().sort();
        if (sort == null || sort.vector() == null)
            return;
        ColumnMetadata vectors = orderColumn();
        VectorType<?> type = (VectorType<?>) vectors.type;
        if (sort.vector().length != type.dimension)
            throw new InvalidRequestException("$vector has " + sort.vector().length + " numbers, but the vectors in column " + vectors.name + " have " + type.dimension);
        ANNOptions options = sort.candidates() == 0 ? ANNOptions.NONE : ANNOptions.create(sort.candidates(), null);
        filter.addANNExpression(vectors, type.decomposeAsFloat(sort.vector()), options);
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
        return rest == conditions() ? this : new JsonExpression(this, new Parsed(table, rest, textPaths), rankedText);
    }

    /**
     * @return the expression with a filter that keeps every document
     */
    public JsonExpression withoutFilter()
    {
        return new JsonExpression(this, new Parsed(table, conditions().withoutFilter(), textPaths), rankedText);
    }

    @Override
    public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
    {
        return isSatisfiedBy(partitionKey, row, nowInSec, null, steps -> {});
    }

    /**
     * @param indexed tells of the document that an index has found it, and that it needn't be tested
     * @param work gets the steps for the words of the document
     */
    public boolean isSatisfiedBy(DecoratedKey partitionKey, Row row, long nowInSec, @Nullable Predicate<RowDocument> indexed, SearchLimit work)
    {
        RowDocument document = documents.documentOf(partitionKey, row);
        if (document == null || !document.isLive(nowInSec))
            return false;

        // the matcher sees only the partition key and the live document
        Match last = lastMatch;
        if (last != null && last.key == partitionKey && last.document.isSameAs(document))
            return last.matches;

        JsonMatcher matcher = parsed().matcher;
        boolean matches = indexed != null && document.isFasterToCompare(matcher) && indexed.test(document) ||
                          document.matches(matcher, partitionKey.getKey(), nowInSec, words -> work.spend(SearchSteps.wordsTested(words)));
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
        RowDocument document = documents.documentOf(entry.place.key.partitionKey, row);
        return document != null && document.isLive(nowInSec) && document.isFasterToCompare(parsed().matcher) && entry.matches(document);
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
        RowDocument live = documents.documentOf(key.partitionKey, row);
        MatchedDocument document = live == null || !live.isLive(nowInSec) ? null : live.parse(parsed().matcher, nowInSec);
        if (document == null)
            return null;
        byte[] sortKey = parsed().matcher.matchesParsed(key.partitionKey.getKey(), document) ? sortKey(key, document) : null;
        work.spend(Ints.saturatedCast((long) SearchSteps.wordsRead(document.analyzedWords()) + SearchSteps.wordsTested(document.wordsOfPhrases())));
        return sortKey == null ? null : new SortedPlace(compact(sortKey), key);
    }

    /**
     * @return the same with the first field of the sort only
     */
    public JsonExpression withFirstOfSort()
    {
        return new JsonExpression(this, new Parsed(table, conditions().withFirstOfSort(), textPaths), rankedText);
    }

    /**
     * @return where the document is in the order of a sorted query, whether it matches the filter or not, no bytes if the query has no order, {@code null} if the
     * text isn't valid or isn't found by the search that gives the order
     */
    @Nullable
    public byte[] sortKey(@Nullable RowKey key, RowDocument document)
    {
        MatchedDocument parsed = document.parse(parsed().matcher, 0);
        return parsed == null ? null : sortKey(key, parsed);
    }

    public byte[] compact(byte[] sortKey)
    {
        KeyColumns keys = keyColumns();
        return keys == null ? sortKey : keys.compact(sortKey);
    }

    @Nullable
    private byte[] sortKey(@Nullable RowKey key, MatchedDocument document)
    {
        if (query().sort() == null)
            return ByteArrayUtil.EMPTY_BYTE_ARRAY;
        PathLookup[] paths = parsed().sortPaths;
        if (paths != null)
        {
            SortOrder sort = query().sort();
            if (!sort.isCompound())
                return Encodings.sortKey(paths[0].find(document.root()), AbstractJsonIndex.SORT_KEY_BYTES);
            byte[][] values = new byte[paths.length][];
            for (int i = 0; i < paths.length; i++)
                values[i] = paths[i] == null ? keyColumns().value(i, key)
                                             : sort.fields().get(i).value(Encodings.sortKey(paths[i].find(document.root()), AbstractJsonIndex.SORT_KEY_BYTES));
            return sort.join(values);
        }
        if (scorer == null)
            throw new IllegalStateException("The words of the search have no weights yet");
        float score = scorer.score(document.text());
        return Float.isNaN(score) ? null : SortedPlace.scoreKey(score);
    }
}
