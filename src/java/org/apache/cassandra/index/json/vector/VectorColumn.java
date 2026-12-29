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

package org.apache.cassandra.index.json.vector;

import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.disk.vector.VectorValidation;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

/**
 * The column beside the document that {@code $vector} in a query means, with its index.
 */
public final class VectorColumn
{
    public final ColumnMetadata column;
    final StorageAttachedIndex index;
    private final VectorSimilarityFunction similarity;
    private final int dimension;

    private VectorColumn(ColumnMetadata column, StorageAttachedIndex index)
    {
        this.column = column;
        this.index = index;
        this.similarity = index.getIndexContext().getIndexWriterConfig().getSimilarityFunction();
        this.dimension = ((VectorType<?>) column.type).dimension;
    }

    /**
     * @param name of the column, {@code null} for the only one of the table with vectors
     * @return {@code null} if it has no index
     */
    @Nullable
    public static VectorColumn of(TableMetadata table, @Nullable String name, SecondaryIndexManager indexes)
    {
        ColumnMetadata column = target(table, name);
        for (Index index : indexes.listIndexes())
        {
            if (!(index instanceof StorageAttachedIndex))
                continue;
            IndexContext context = ((StorageAttachedIndex) index).getIndexContext();
            if (context.isVector() && context.getDefinition().name.equals(column.name))
                return new VectorColumn(column, (StorageAttachedIndex) index);
        }
        return null;
    }

    /**
     * @param name of the column, {@code null} for the only one of the table with vectors
     */
    public static ColumnMetadata target(TableMetadata table, @Nullable String name)
    {
        return name == null ? onlyColumn(table) : column(table, name);
    }

    /**
     * @throws InvalidRequestException if the table has no such column
     */
    public static ColumnMetadata column(TableMetadata table, String name)
    {
        for (ColumnMetadata column : table.regularColumns())
        {
            if (column.name.toString().equals(name) && isVector(column))
                return column;
        }
        throw new InvalidRequestException("The table has no regular column " + name + " of type vector<float, n>");
    }

    private static ColumnMetadata onlyColumn(TableMetadata table)
    {
        ColumnMetadata only = null;
        for (ColumnMetadata column : table.regularColumns())
        {
            if (!isVector(column))
                continue;
            if (only != null)
                throw new InvalidRequestException("$vector could be " + only.name + " or " + column.name + ": name one in the option vector_column of the JSON index");
            only = column;
        }
        if (only == null)
            throw new InvalidRequestException("A sort by $vector needs a column of type vector<float, n> beside the document");
        return only;
    }

    private static boolean isVector(ColumnMetadata column)
    {
        return column.type instanceof VectorType && ((VectorType<?>) column.type).elementType instanceof FloatType;
    }

    /**
     * @throws IndexNotAvailableException if this node hasn't built the index of the vectors yet
     */
    public void checkQueryable(SecondaryIndexManager indexes)
    {
        if (!indexes.isIndexQueryable(index))
            throw new IndexNotAvailableException(index);
    }

    public boolean isDropped()
    {
        return index.getIndexContext().isDropped();
    }

    public void validate(float[] query)
    {
        if (query.length != dimension)
            throw new InvalidRequestException("$vector has " + query.length + " numbers, but the vectors in column " + column.name + " have " + dimension);
        VectorValidation.validateIndexable(query, similarity);
    }

    /**
     * @return whether a score is the smaller the larger the numbers of the vectors are
     */
    boolean isDistance()
    {
        return similarity == VectorSimilarityFunction.EUCLIDEAN;
    }

    /**
     * Large numbers can cancel out in a dot product, and then little is right in a sum of floats. In vectors of unit length there are none.
     * A segment with NVQ doesn't have the full vectors.
     *
     * @return whether the errors of all scores that the index computes for candidates are small
     */
    boolean hasNearScores()
    {
        boolean canCancelOut = similarity == VectorSimilarityFunction.DOT_PRODUCT;
        IndexContext context = index.getIndexContext();
        // a memtable that is flushed meanwhile is in the view then
        for (MemtableIndex memtable : context.getLiveMemtables().values())
        {
            if (canCancelOut && !((VectorMemtableIndex) memtable).containsUnitVectors())
                return false;
        }
        for (SSTableIndex sstable : context.getView().getIndexes())
        {
            for (Segment segment : sstable.getSegments())
            {
                V2VectorIndexSearcher searcher = (V2VectorIndexSearcher) segment.getIndexSearcher();
                if (searcher.usesNVQ() || canCancelOut && !searcher.containsUnitVectors())
                    return false;
            }
        }
        return true;
    }

    /**
     * @return how large the error of the scores for a query is, for vectors that have {@link #hasNearScores near ones}
     */
    float scale(float[] query)
    {
        if (similarity != VectorSimilarityFunction.DOT_PRODUCT)
            return 1;
        return (float) Math.max(1, Math.sqrt(squares(query)));
    }

    public static double squares(float[] query)
    {
        double squares = 0;
        for (float number : query)
            squares += (double) number * number;
        return squares;
    }

    /**
     * The similarity on the scale of the CQL functions. It is added up in one order, so it has the same bits on all machines, unlike the scores of the index.
     *
     * @return {@code null} if the row has no vector
     */
    @Nullable
    public Float score(Row row, float[] query, double ofQuery, long nowInSec)
    {
        Cell<?> cell = row.getCell(column);
        if (cell == null || !cell.isLive(nowInSec))
            return null;
        float score = score(cell.buffer(), query, ofQuery);
        return Float.isNaN(score) ? null : score;
    }

    private float score(ByteBuffer vector, float[] query, double ofQuery)
    {
        int position = vector.position();
        double product = 0;
        switch (similarity)
        {
            case COSINE:
                double ofVector = 0;
                for (int i = 0; i < query.length; i++)
                {
                    double b = vector.getFloat(position + i * Float.BYTES);
                    product += query[i] * b;
                    ofVector += b * b;
                }
                return (float) ((1 + product / Math.sqrt(ofQuery * ofVector)) / 2);
            case DOT_PRODUCT:
                for (int i = 0; i < query.length; i++)
                    product += (double) query[i] * vector.getFloat(position + i * Float.BYTES);
                return (float) ((1 + product) / 2);
            case EUCLIDEAN:
                double distance = 0;
                for (int i = 0; i < query.length; i++)
                {
                    double difference = (double) query[i] - vector.getFloat(position + i * Float.BYTES);
                    distance += difference * difference;
                }
                return (float) (1 / (1 + distance));
            default:
                throw new IllegalStateException("Unknown similarity " + similarity);
        }
    }
}
