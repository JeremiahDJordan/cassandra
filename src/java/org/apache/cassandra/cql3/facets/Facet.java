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
package org.apache.cassandra.cql3.facets;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.VariableSpecifications;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.guardrails.Threshold;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.StringType;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.JsonUtils;

/**
 * A facet of a SELECT, which counts the rows that match the WHERE clause in buckets: one per value of a column, one per
 * range of its values, or one per condition.
 */
public abstract class Facet
{
    public final String name;

    protected Facet(String name)
    {
        this.name = name;
    }

    /**
     * Adds the columns that the facet reads.
     */
    abstract void addColumnsTo(Set<ColumnMetadata> columns);

    abstract void addFunctionsTo(List<Function> functions);

    /**
     * @param size the memory that the buckets of the request take, to which the counter adds its own
     */
    abstract Counter newCounter(QueryOptions options, Threshold.GuardedCounter size);

    /**
     * Counts the rows of one request.
     */
    public static abstract class Counter
    {
        /**
         * @param keyComponents the components of the partition key
         * @param row the row to count, or {@code null} for a partition that only has static content
         */
        abstract void add(DecoratedKey key, ByteBuffer[] keyComponents, Row staticRow, @Nullable Row row, long nowInSec);

        /**
         * Returns the number of values that the conditions of the facet compare, after applying any index analyzers.
         */
        int numFilteredValues()
        {
            return 0;
        }

        /**
         * Returns the buckets by descending count, with the bucket of the rows without a value last.
         */
        abstract List<Bucket> buckets();
    }

    static final class Bucket
    {
        /** The value, range or condition of the bucket, {@code null} for the rows without a value. */
        @Nullable
        final String text;
        /** The value as JSON, {@code null} if it is the text as a JSON string. */
        @Nullable
        private final String json;
        final long count;

        private Bucket(@Nullable String text, @Nullable String json, long count)
        {
            this.text = text;
            this.json = json;
            this.count = count;
        }

        static Bucket ofNull(long count)
        {
            return new Bucket(null, "null", count);
        }

        static Bucket ofText(String text, long count)
        {
            return new Bucket(text, null, count);
        }

        static Bucket ofValue(AbstractType<?> type, ByteBuffer value, long count)
        {
            if (type instanceof StringType)
                return ofText(type.getString(value), count);

            String json = type.toJSONString(value, ProtocolVersion.CURRENT);
            // JSON has no NaN and infinite numbers
            if (json.equals("null"))
                return ofText(type.getString(value), count);

            return new Bucket(json.startsWith("\"") ? json.substring(1, json.length() - 1) : json, json, count);
        }

        String json()
        {
            return json == null ? quote(text) : json;
        }
    }

    static String quote(String text)
    {
        return '"' + JsonUtils.quoteAsJsonString(text) + '"';
    }

    public static abstract class Raw
    {
        @Nullable
        private ColumnIdentifier alias;

        public void setAlias(ColumnIdentifier alias)
        {
            this.alias = alias;
        }

        protected String name(String defaultName)
        {
            return alias == null ? defaultName : alias.toString();
        }

        abstract Facet prepare(TableMetadata table, VariableSpecifications boundNames, IndexHints indexHints) throws InvalidRequestException;
    }
}
