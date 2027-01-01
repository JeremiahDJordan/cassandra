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

package org.apache.cassandra.index.json.query;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.schema.ColumnMetadata;

import static org.apache.cassandra.index.json.query.SearchWriter.list;
import static org.apache.cassandra.index.json.query.SearchWriter.object;
import static org.apache.cassandra.index.json.query.SearchWriter.value;

/** Reads the value of expr() once, then chooses its language. */
public abstract class SearchParser
{
    private final Supplier<ColumnMetadata> vectorColumn;
    final int limit;
    final boolean count;
    private int clauses;

    SearchParser(Supplier<ColumnMetadata> vectorColumn, int limit, boolean count)
    {
        this.vectorColumn = vectorColumn;
        this.limit = limit;
        this.count = count;
    }

    /**
     * @param conditions written for paths in the CQL statement
     * @param conditionCount the number before grouping them
     * @param order written for ORDER BY on paths
     * @param hasOrdering whether another index orders the rows
     */
    public static ByteBuffer translate(ByteBuffer input, @Nullable TextPaths texts, Supplier<ColumnMetadata> vectorColumn, int limit, boolean count,
                                       List<String> conditions, int conditionCount, @Nullable String order, boolean hasOrdering)
    {
        ObjectValue root;
        try
        {
            root = QueryExpressionParser.read(input, DocumentLimits.write().maxNumberLength);
        }
        catch (InvalidExpressionException e)
        {
            throw new InvalidRequestException(e.getMessage());
        }
        if (root.get("query") != null && root.get("filter") != null)
            throw error("filter", "Use either query for OpenSearch or filter for the Data API");
        boolean openSearch = root.get("query") != null || root.get("filter") == null && isOpenSearchSort(root.get("sort"));
        SearchParser parser = openSearch ? new OpenSearchParser(texts, vectorColumn, limit, count)
                                         : new DataApiParser(vectorColumn, limit, count);
        parser.clauses = conditionCount;
        return parser.translate(root, conditions, order, hasOrdering);
    }

    private static boolean isOpenSearchSort(@Nullable JsonValue sort)
    {
        if (!(sort instanceof ObjectValue))
            return sort != null && (sort.kind() == Kind.STRING || sort.kind() == Kind.ARRAY);
        ObjectValue fields = (ObjectValue) sort;
        return fields.size() > 0 && !fields.name(0).startsWith("$") && (fields.value(0).kind() == Kind.OBJECT || fields.value(0).kind() == Kind.STRING);
    }

    abstract ByteBuffer translate(ObjectValue root, List<String> conditions, @Nullable String order, boolean hasOrdering);

    static void checkDepth(int depth, String at)
    {
        if (depth > FilterLimits.MAX_DEPTH)
            throw error(at, "More than " + FilterLimits.MAX_DEPTH + " nested queries");
    }

    void countClause(String at)
    {
        if (++clauses > FilterLimits.MAX_CLAUSES)
            throw error(at, "More than " + FilterLimits.MAX_CLAUSES + " clauses");
    }

    static void checkList(JsonValue values, String at, int max)
    {
        if (!(values instanceof ArrayValue))
            throw error(at, "Expected an array of values");
        if (values.size() > max)
            throw error(at, "More than " + max + " values");
    }

    String vector(JsonValue vector, @Nullable String name, String at, String position)
    {
        ColumnMetadata column;
        try
        {
            column = vectorColumn.get();
        }
        catch (InvalidRequestException e)
        {
            throw error(at, name == null ? e.getMessage() : "knn needs one vector column. Set vector_column on the index if the table has several");
        }
        if (name != null && !name.equals(column.name.toString()))
            throw error(at, "knn needs the vector column " + column.name);
        int dimension = ((VectorType<?>) column.type).dimension;
        if (name == null && vector.kind() == Kind.BINARY)
        {
            ByteBuffer bytes = ByteBuffer.wrap(Base64.getDecoder().decode(((TextValue) vector).text()));
            if (bytes.remaining() != dimension * Float.BYTES)
                throw error(position, "Expected " + dimension + " floats");
            while (bytes.hasRemaining())
                if (!Float.isFinite(bytes.getFloat()))
                    throw error(position, "Not a finite float");
        }
        else
        {
            if (!(vector instanceof ArrayValue) || vector.size() != dimension)
                throw error(position, "Expected " + dimension + " numbers");
            List<String> floats = new ArrayList<>(dimension);
            for (int i = 0; i < dimension; i++)
            {
                String place = position + '[' + i + ']';
                float number = (float) finite(((ArrayValue) vector).element(i), place);
                if (!Float.isFinite(number))
                    throw error(place, "Not a finite float");
                floats.add(Float.toString(number));
            }
            return object("$vector", list(floats));
        }
        return object("$vector", value(vector));
    }

    static ObjectValue asObject(JsonValue value, String at)
    {
        if (!(value instanceof ObjectValue))
            throw error(at, "Expected an object");
        return (ObjectValue) value;
    }

    static boolean bool(JsonValue value, String at)
    {
        if (!(value instanceof BooleanValue))
            throw error(at, "Expected a boolean");
        return ((BooleanValue) value).value();
    }

    static Number number(JsonValue value, String at)
    {
        if (!(value instanceof NumberValue))
            throw error(at, "Expected a number");
        NumberValue number = (NumberValue) value;
        Number canonical = number.canonical();
        if (canonical == null)
            throw error(at, "Number out of range");
        try
        {
            if (new BigDecimal(number.text()).compareTo(new BigDecimal(canonical.toString())) != 0)
                throw error(at, "More digits than a double can hold. Store such numbers as text");
        }
        catch (NumberFormatException e)
        {
            throw error(at, "Number out of range");
        }
        return canonical;
    }

    /** One that isn't compared with values of documents, so with any number of digits. */
    static double finite(JsonValue value, String at)
    {
        if (!(value instanceof NumberValue))
            throw error(at, "Expected a number");
        return decimal(((NumberValue) value).text(), at);
    }

    static double decimal(String text, String at)
    {
        try
        {
            double value = new BigDecimal(text).doubleValue();
            if (Double.isFinite(value))
                return value;
        }
        catch (NumberFormatException e)
        {
            throw error(at, "Expected a number");
        }
        throw error(at, "Expected a finite number");
    }

    static InvalidRequestException error(String at, String message)
    {
        return new InvalidRequestException(message + " at " + at);
    }
}
