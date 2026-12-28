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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import com.google.common.collect.ImmutableList;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.cql3.VariableSpecifications;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.guardrails.Threshold;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;

/**
 * The facets of a SELECT. Their result has a row per bucket, with the name of the facet, the value of the bucket as
 * text and its number of rows, or is a JSON object with an array of the buckets of each facet.
 */
public final class Facets
{
    /** The key of the facets in the custom payload of a response. */
    public static final String PAYLOAD_KEY = "facets";

    private final TableMetadata table;
    private final List<Facet> facets;
    private final Set<ColumnMetadata> columns = new LinkedHashSet<>();
    private final boolean isJson;
    private final ResultSet.ResultMetadata metadata;

    private Facets(TableMetadata table, List<Facet> facets, boolean isJson)
    {
        this.table = table;
        this.facets = facets;
        this.isJson = isJson;
        for (Facet facet : facets)
            facet.addColumnsTo(columns);
        this.metadata = new ResultSet.ResultMetadata(isJson ? ImmutableList.of(resultColumn(PAYLOAD_KEY, UTF8Type.instance))
                                                            : ImmutableList.of(resultColumn("facet", UTF8Type.instance),
                                                                               resultColumn("value", UTF8Type.instance),
                                                                               resultColumn("count", LongType.instance)));
    }

    /**
     * @param isJson whether the result is a single text, the JSON object for the custom payload of a response
     */
    public static Facets prepare(TableMetadata table, VariableSpecifications boundNames, IndexHints indexHints, List<Facet.Raw> facets, boolean isJson)
    throws InvalidRequestException
    {
        List<Facet> prepared = new ArrayList<>(facets.size());
        // the markers of facets don't tell the partition that is read
        VariableSpecifications facetNames = boundNames.withoutTargetColumns();
        Set<String> names = new HashSet<>();
        for (Facet.Raw raw : facets)
        {
            Facet facet = raw.prepare(table, facetNames, indexHints);
            checkTrue(names.add(facet.name), "Several facets are named %s, name them with AS", facet.name);
            prepared.add(facet);
        }
        return new Facets(table, prepared, isJson);
    }

    private ColumnSpecification resultColumn(String name, AbstractType<?> type)
    {
        return new ColumnSpecification(table.keyspace, table.name, new ColumnIdentifier(name, true), type);
    }

    public ResultSet.ResultMetadata getResultMetadata()
    {
        return metadata;
    }

    /**
     * Returns the columns that the facets read.
     */
    public Collection<ColumnMetadata> columns()
    {
        return columns;
    }

    public void addFunctionsTo(List<Function> functions)
    {
        for (Facet facet : facets)
            facet.addFunctionsTo(functions);
    }

    /**
     * Binds the facets to the values of a request.
     */
    public Counts newCounts(QueryOptions options, ClientState state)
    {
        return new Counts(options, state);
    }

    /**
     * The counts of one request.
     */
    public final class Counts
    {
        private final Threshold.GuardedCounter size;
        private final Facet.Counter[] counters;

        private Counts(QueryOptions options, ClientState state)
        {
            this.size = Guardrails.facetBucketsSize.newCounter(() -> table.toString(), false, state);
            this.counters = new Facet.Counter[facets.size()];
            for (int i = 0; i < counters.length; i++)
                counters[i] = facets.get(i).newCounter(options, size);
        }

        /**
         * Guards the number of filters of a query with its facets, whose conditions are evaluated for each row as well.
         *
         * @param rowFilter the filter of the rows to count
         */
        public void guardFilters(RowFilter rowFilter, ClientState state)
        {
            if (rowFilter.isUnsatisfiable() || !Guardrails.queryFilters.enabled(state))
                return;

            int filteredValues = rowFilter.root().numFilteredValues();
            for (Facet.Counter counter : counters)
                filteredValues += counter.numFilteredValues();
            Guardrails.queryFilters.guard(filteredValues, "Select query", false, state);
        }

        /**
         * Returns the counters of the facets, or {@code null} if one of them needs whole rows.
         */
        @Nullable
        public List<FacetValueCounter> valueCounters()
        {
            List<FacetValueCounter> valueCounters = new ArrayList<>(counters.length);
            for (Facet.Counter counter : counters)
            {
                if (!(counter instanceof FacetValueCounter))
                    return null;
                valueCounters.add((FacetValueCounter) counter);
            }
            return valueCounters;
        }

        /**
         * @param countStaticContent whether a partition that only has static content counts as a row, as it does in the
         *                           result of the same SELECT without facets
         */
        public void add(PartitionIterator partitions, boolean countStaticContent, long nowInSec)
        {
            while (partitions.hasNext())
            {
                try (RowIterator partition = partitions.next())
                {
                    DecoratedKey key = partition.partitionKey();
                    ByteBuffer[] keyComponents = SelectStatement.getComponents(table, key);
                    Row staticRow = partition.staticRow();
                    if (!partition.hasNext() && !staticRow.isEmpty() && countStaticContent)
                        add(key, keyComponents, staticRow, null, nowInSec);
                    while (partition.hasNext())
                        add(key, keyComponents, staticRow, partition.next(), nowInSec);
                }
            }
        }

        private void add(DecoratedKey key, ByteBuffer[] keyComponents, Row staticRow, Row row, long nowInSec)
        {
            for (Facet.Counter counter : counters)
                counter.add(key, keyComponents, staticRow, row, nowInSec);
        }

        /**
         * @param limit the maximum number of rows of the result
         */
        public ResultSet toResultSet(int limit)
        {
            size.checkAndTriggerWarning();
            ResultSet result = new ResultSet(metadata.copy());
            if (isJson)
            {
                result.addRow(Collections.singletonList(ByteBufferUtil.bytes(toJson())));
                return result;
            }

            for (int i = 0; i < counters.length; i++)
            {
                ByteBuffer name = ByteBufferUtil.bytes(facets.get(i).name);
                for (Facet.Bucket bucket : counters[i].buckets())
                {
                    if (result.size() >= limit)
                        return result;
                    result.addRow(Arrays.asList(name,
                                                bucket.text == null ? null : ByteBufferUtil.bytes(bucket.text),
                                                ByteBufferUtil.bytes(bucket.count)));
                }
            }
            return result;
        }

        private String toJson()
        {
            StringBuilder json = new StringBuilder("{");
            for (int i = 0; i < counters.length; i++)
            {
                json.append(i == 0 ? "" : ", ").append(Facet.quote(facets.get(i).name)).append(": [");
                String separator = "";
                for (Facet.Bucket bucket : counters[i].buckets())
                {
                    json.append(separator).append("{\"value\": ").append(bucket.json()).append(", \"count\": ").append(bucket.count).append('}');
                    separator = ", ";
                }
                json.append(']');
            }
            return json.append('}').toString();
        }
    }
}
