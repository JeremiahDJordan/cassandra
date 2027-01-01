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
package org.apache.cassandra.index.json.search;

import java.io.IOException;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.plan.TopKProcessor;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedOrder;
import org.apache.cassandra.service.reads.sorted.SortedPlace;

/**
 * The order of a query on a JSON index. For a sort by score it has the weights of the words, which the coordinator has
 * found out from the nodes.
 */
public final class JsonOrder implements SortedOrder
{
    /** Of a ranked search, for one place among those of the node, each with {@link SearchLimit#BYTES_OF_AN_OPEN_LIST}. */
    static final int LISTS_OF_A_PLACE = 1000;
    /** In place of the number of words, on a page whose coordinator hasn't asked for the counts. */
    static final long UNKNOWN_WORDS = -1;

    /** With the weights, if it has any. */
    final JsonExpression expression;
    /** That the filter lets through on a node, if they are so few that all words count, or {@link NarrowSearch#NOT_FEW}. */
    final int fewRows;
    /** Of {@link org.apache.cassandra.index.json.text.TextStatistics#foundWords}, or {@link #UNKNOWN_WORDS}. */
    final long foundWords;
    /** The same with the terms that match the patterns, for the nodes in {@link #countedRanges}, or {@code null}. */
    @Nullable
    private final JsonOrder withFoundWords;
    /** See {@link StatisticsRound#countedRanges}. */
    private final Map<InetAddressAndPort, ReplicatedRanges> countedRanges;

    public JsonOrder(JsonExpression expression)
    {
        this(expression, NarrowSearch.NOT_FEW, UNKNOWN_WORDS);
    }

    JsonOrder(JsonExpression expression, int fewRows, long foundWords)
    {
        this(expression, fewRows, foundWords, null, Collections.emptyMap());
    }

    JsonOrder(JsonExpression expression, int fewRows, long foundWords, @Nullable JsonOrder withFoundWords, Map<InetAddressAndPort, ReplicatedRanges> countedRanges)
    {
        this.expression = expression;
        this.fewRows = fewRows;
        this.foundWords = foundWords;
        this.withFoundWords = withFoundWords;
        this.countedRanges = countedRanges;
    }

    @Override
    public SortedOrder forReplica(InetAddressAndPort node, List<AbstractBounds<PartitionPosition>> ranges)
    {
        ReplicatedRanges counted = countedRanges.get(node);
        if (withFoundWords == null || counted == null)
            return this;
        for (AbstractBounds<PartitionPosition> range : ranges)
        {
            if (!counted.contains(range))
                return this;
        }
        return withFoundWords;
    }

    public static JsonOrder deserialize(JsonExpression expression, DataInputPlus in) throws IOException
    {
        RankedText rankedText = RankedText.serializer.deserialize(in, MessagingService.current_version);
        int fewRows = NarrowSearch.readFewRows(in);
        return new JsonOrder(expression.withRankedText(rankedText), fewRows, in.readUnsignedVInt() + UNKNOWN_WORDS);
    }

    @Override
    public void serialize(DataOutputPlus out) throws IOException
    {
        if (expression.rankedText() == null)
            return;
        RankedText.serializer.serialize(expression.rankedText(), out, MessagingService.current_version);
        NarrowSearch.writeFewRows(fewRows, out);
        out.writeUnsignedVInt(foundWords - UNKNOWN_WORDS);
    }

    @Override
    public int serializedSize()
    {
        if (expression.rankedText() == null)
            return 0;
        return Math.toIntExact(RankedText.serializer.serializedSize(expression.rankedText(), MessagingService.current_version)
                               + NarrowSearch.sizeOfFewRows(fewRows) + TypeSizes.sizeofUnsignedVInt(foundWords - UNKNOWN_WORDS));
    }

    @Override
    @Nullable
    public SortedPlace place(RowKey key, Row row, long nowInSec)
    {
        return expression.place(key, row, nowInSec);
    }

    @Override
    public Comparator<SortedPlace> comparator()
    {
        return expression.order();
    }

    @Override
    public void validate(SortedPlace place)
    {
        SortOrder sort = expression.query().sort();
        if (sort != null && sort.isCompound())
            sort.split(place.sortKey);
        if ((sort == null) != (place.sortKey.length == 0) || sort != null && sort.search() != null && !isScore(place.sortKey))
            throw new IllegalArgumentException("No row of the query has this place");
        expression.table().comparator.validate(place.key.clustering(expression.table().comparator));
    }

    private static boolean isScore(byte[] sortKey)
    {
        if (sortKey.length != Float.BYTES)
            return false;
        float score = SortedPlace.score(sortKey);
        return score >= 0 && score < Float.POSITIVE_INFINITY;
    }

    @Override
    public IndexMetadata index()
    {
        return expression.getTargetIndex();
    }

    /**
     * @return one for each 1,000 lists that a ranked search opens
     */
    @Override
    public int slots()
    {
        SortOrder sort = expression.query().sort();
        if (sort == null || sort.search() == null)
            return 0;
        RankedText ranked = expression.rankedText();
        // it fails when it begins
        if (ranked == null)
            return 1;
        // most of the words that may match before the rows of the filter are read never do, and with more lists than it may open a search reads one after the other
        if (fewRows != NarrowSearch.NOT_FEW && ranked.best() == null)
            return 1;
        long found = ranked.maxFoundTerms(sort.search());
        // this node can have more words than the ones that have counted
        if (ranked.best() != null)
            found = Math.min(PageLimit.maxOtherWords(), foundWords == UNKNOWN_WORDS ? Long.MAX_VALUE : 2 * foundWords);
        return Math.max(1, (ranked.maxLists(found) + LISTS_OF_A_PLACE - 1) / LISTS_OF_A_PLACE);
    }

    @Override
    public boolean countsRows()
    {
        return true;
    }

    @Override
    public FilteredPartition result(SortedPlace place, FilteredPartition row)
    {
        if (!expression.isScoreSelected())
            return row;
        ColumnMetadata column = ColumnMetadata.syntheticScoreColumn(row.metadata(), FloatType.instance);
        float score = SortedPlace.score(place.sortKey);
        return FilteredPartition.create(Transformation.apply(row.rowIterator(), new Transformation<RowIterator>()
        {
            @Override
            protected Row applyToRow(Row found)
            {
                return TopKProcessor.withScore(found, column, score);
            }
        }));
    }
}
