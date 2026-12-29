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

package org.apache.cassandra.db.filter;

import java.io.IOException;
import java.util.Map;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.commons.lang3.StringUtils;

/** Matching and multi-column scoring options for BM25 queries. */
public final class BM25Options
{
    public static final BM25Options NONE = new BM25Options(0, false, false);
    private static final String OPERATOR = "operator";
    private static final String MINIMUM = "minimum_should_match";
    private static final String TYPE = "type";
    private static final String BEST_FIELDS = "best_fields";
    private static final String CROSS_FIELDS = "cross_fields";
    private static final String INVALID_MINIMUM = "minimum_should_match must be a positive integer or a percentage from 1% to 100%";

    // Zero denotes AND. Negative values encode percentages so replicas can apply them after analysis.
    private final int minimum;
    private final boolean crossFields;
    private final boolean explicitType;

    private BM25Options(int minimum, boolean crossFields, boolean explicitType)
    {
        this.minimum = minimum;
        this.crossFields = crossFields;
        this.explicitType = explicitType;
    }

    public static BM25Options fromMap(Map<String, String> options)
    {
        for (String key : options.keySet())
            if (!OPERATOR.equals(key) && !MINIMUM.equals(key) && !TYPE.equals(key))
                throw new InvalidRequestException("Unknown bm25_options key '" + key + "'");

        String type = options.get(TYPE);
        boolean crossFields = false;
        boolean explicitType = type != null;
        if (explicitType)
        {
            if (CROSS_FIELDS.equalsIgnoreCase(type))
                crossFields = true;
            else if (!BEST_FIELDS.equalsIgnoreCase(type))
                throw new InvalidRequestException("bm25_options type must be best_fields or cross_fields");
        }

        String operator = options.get(OPERATOR);
        if (operator != null && !"AND".equalsIgnoreCase(operator) && !"OR".equalsIgnoreCase(operator))
            throw new InvalidRequestException("bm25_options operator must be AND or OR");

        String value = options.get(MINIMUM);
        if (value == null)
        {
            int min = "OR".equalsIgnoreCase(operator) ? 1 : 0;
            return min == 0 && !crossFields && !explicitType ? NONE : new BM25Options(min, crossFields, explicitType);
        }
        if ("AND".equalsIgnoreCase(operator))
            throw new InvalidRequestException("Cannot combine minimum_should_match with operator AND");

        boolean percentage = value.endsWith("%");
        try
        {
            int count = Integer.parseInt(value, 0, value.length() - (percentage ? 1 : 0), 10);
            if (value.charAt(0) == '+' || count <= 0 || (percentage && count > 100))
                throw new InvalidRequestException(INVALID_MINIMUM);
            return new BM25Options(percentage ? -count : count, crossFields, explicitType);
        }
        catch (NumberFormatException e)
        {
            throw new InvalidRequestException(INVALID_MINIMUM);
        }
    }

    public boolean isDisjunctive()
    {
        return minimum != 0;
    }

    public boolean isCrossFields()
    {
        return crossFields;
    }

    public boolean hasExplicitType()
    {
        return explicitType;
    }

    public BM25Options withCrossFields(boolean crossFields)
    {
        if (this.crossFields == crossFields)
            return this;
        return minimum == 0 && !crossFields && !explicitType ? NONE : new BM25Options(minimum, crossFields, explicitType || crossFields);
    }

    public int minimumShouldMatch(int uniqueTerms)
    {
        if (minimum == 0)
            return uniqueTerms;
        return minimum > 0 ? minimum : Math.max(1, (int) ((long) uniqueTerms * -minimum / 100));
    }

    public String toCQLString()
    {
        if (minimum == 0 && !crossFields)
            return StringUtils.EMPTY;
        StringBuilder sb = new StringBuilder("{");
        if (minimum == 1)
            sb.append('\'').append(OPERATOR).append("': 'OR'");
        else if (minimum != 0)
            sb.append('\'').append(MINIMUM).append("': '").append(minimum > 0 ? minimum : -minimum + "%").append('\'');
        if (crossFields)
        {
            if (sb.length() > 1)
                sb.append(", ");
            sb.append('\'').append(TYPE).append("': '").append(CROSS_FIELDS).append('\'');
        }
        sb.append('}');
        return sb.toString();
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        BM25Options other = (BM25Options) o;
        return minimum == other.minimum && crossFields == other.crossFields;
    }

    @Override
    public int hashCode()
    {
        return 31 * Integer.hashCode(minimum) + Boolean.hashCode(crossFields);
    }

    void serialize(DataOutputPlus out) throws IOException
    {
        out.writeInt(minimum);
    }

    static BM25Options deserialize(DataInputPlus in, boolean crossFields) throws IOException
    {
        int value = in.readInt();
        if (value == 0 || value < -100)
            throw new IOException(INVALID_MINIMUM);
        return new BM25Options(value, crossFields, crossFields);
    }

    static BM25Options deserialize(DataInputPlus in) throws IOException
    {
        return deserialize(in, false);
    }
}
