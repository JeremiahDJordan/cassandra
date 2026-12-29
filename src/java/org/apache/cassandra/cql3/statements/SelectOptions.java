/*
 * Copyright DataStax, Inc.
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
package org.apache.cassandra.cql3.statements;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Map;
import java.util.Set;

import javax.annotation.Nullable;

import com.google.common.collect.ImmutableSet;

import org.apache.cassandra.cql3.AbstractMarker;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.QualifiedName;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.Term;
import org.apache.cassandra.cql3.VariableSpecifications;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.BM25Options;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.OptimizerOptions;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestValidationException;
import org.apache.cassandra.gms.DataStaxFeatureSupport;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.db.filter.ANNOptions.RERANK_K_OPTION_NAME;
import static org.apache.cassandra.db.filter.ANNOptions.USE_PRUNING_OPTION_NAME;

/**
 * {@code WITH option1=... AND option2=...} options for SELECT statements.
 */
public class SelectOptions extends PropertyDefinitions
{
    public static final SelectOptions EMPTY = new SelectOptions();
    public static final String ANN_OPTIONS = "ann_options";
    public static final String BM25_OPTIONS = "bm25_options";
    public static final String INCLUDED_INDEXES = "included_indexes";
    public static final String EXCLUDED_INDEXES = "excluded_indexes";
    public static final String OPTIMIZER_OPTIONS = "optimizer_options";

    private static final Set<String> keywords = ImmutableSet.of(ANN_OPTIONS, BM25_OPTIONS, INCLUDED_INDEXES, EXCLUDED_INDEXES, OPTIMIZER_OPTIONS);

    /**
     * Error message thrown when {@code included_indexes} and a non-{@code auto} {@code hybrid_sort_order}
     * optimizer option are specified together on the same query. The index hint forces a specific index to
     * be used for sorting, which directly contradicts telling the optimizer to flip the sort order.
     */
    public static final String CONFLICTING_OPTIMIZER_OPTIONS_AND_INDEX_HINTS_ERROR =
            "Cannot combine 'included_indexes' with a non-'auto' 'hybrid_sort_order' optimizer option: " +
            "the index hint forces a specific sort index, but the optimizer option overrides the sort order.";

    private Map<String, AbstractMarker.Raw> annMarkers = Collections.emptyMap();
    private Term rerankK;
    private Term usePruning;
    private ANNOptions annOptions;

    public void addANNOptions(Map<String, String> literals, Map<String, AbstractMarker.Raw> markers)
    {
        addProperty(ANN_OPTIONS, literals);
        annMarkers = markers;
    }

    SelectOptions prepare(TableMetadata table, VariableSpecifications boundNames)
    {
        if (annMarkers.isEmpty())
            return this;

        SelectOptions prepared = new SelectOptions();
        prepared.properties.putAll(properties);
        for (Map.Entry<String, AbstractMarker.Raw> entry : annMarkers.entrySet())
        {
            String name = entry.getKey();
            if (name.equals(RERANK_K_OPTION_NAME))
                prepared.rerankK = prepareMarker(table, boundNames, name, Int32Type.instance, entry.getValue());
            else if (name.equals(USE_PRUNING_OPTION_NAME))
                prepared.usePruning = prepareMarker(table, boundNames, name, BooleanType.instance, entry.getValue());
            else
                throw new InvalidRequestException("Unknown ANN option: " + name);
        }
        return prepared;
    }

    private static Term prepareMarker(TableMetadata table, VariableSpecifications boundNames, String name, AbstractType<?> type, Term.Raw raw)
    {
        ColumnSpecification receiver = new ColumnSpecification(table.keyspace, table.name, new ColumnIdentifier('[' + name + ']', true), type);
        Term marker = raw.prepare(table.keyspace, receiver);
        marker.collectMarkerSpecification(boundNames);
        return marker;
    }

    SelectOptions bind(QueryOptions options)
    {
        if (rerankK == null && usePruning == null)
            return this;

        ANNOptions literals = parseANNOptions();
        SelectOptions bound = new SelectOptions();
        bound.properties.putAll(properties);
        bound.annOptions = ANNOptions.create(bind(rerankK, options, Int32Type.instance, RERANK_K_OPTION_NAME, literals.rerankK),
                                             bind(usePruning, options, BooleanType.instance, USE_PRUNING_OPTION_NAME, literals.usePruning));
        return bound;
    }

    private static <T> T bind(Term marker, QueryOptions options, AbstractType<T> type, String name, T literal)
    {
        if (marker == null)
            return literal;

        ByteBuffer value = marker.bindAndGet(options);
        if (value == ByteBufferUtil.UNSET_BYTE_BUFFER)
            return null;
        if (value == null || !value.hasRemaining())
            throw new InvalidRequestException("Invalid null value of " + name);
        return type.compose(value);
    }

    /**
     * Validates all the {@code SELECT} options.
     *
     * @param state the query state
     * @param consistency the consistency level of the query
     * @param limit the {@code SELECT} query user-provided limit
     * @param indexRegistry the index registry for the queried table
     * @param indexQueryPlan the index query plan for the query, if any
     * @throws InvalidRequestException if any of the options are invalid
     */
    public void validate(ClientState state,
                         TableMetadata table,
                         ConsistencyLevel consistency,
                         int limit,
                         IndexRegistry indexRegistry,
                         @Nullable Index.QueryPlan indexQueryPlan) throws RequestValidationException
    {
        validate(keywords, Collections.emptySet());
        parseANNOptions().validate(state, table.keyspace, consistency, limit);
        IndexHints indexHints = parseIndexHints(table, indexRegistry);
        indexHints.validate(indexQueryPlan);
        if (indexHints != IndexHints.NONE)
            DataStaxFeatureSupport.checkReadSupport(table.keyspace, consistency, MessagingService.VERSION_DS_12, "Index hints are not supported in clusters below DS 12.");
        OptimizerOptions optimizerOptions = parseOptimizerOptions();
        optimizerOptions.validate(table.keyspace, consistency);
        if (!indexHints.included.isEmpty()
            && indexQueryPlan != null
            && indexQueryPlan.isTopK()
            && indexQueryPlan.usesIndexFiltering()
            && optimizerOptions.hybridSortOrder() != OptimizerOptions.HybridSortOrder.AUTO)
        {
            throw new InvalidRequestException(CONFLICTING_OPTIMIZER_OPTIONS_AND_INDEX_HINTS_ERROR);
        }
    }

    /**
     * Parse the ANN Options. Does not validate values of the options or whether peers will be able to process them.
     *
     * @return the ANN options within these options, or {@link ANNOptions#NONE} if no options are present
     * @throws InvalidRequestException if the ANN options are invalid
     */
    public ANNOptions parseANNOptions() throws RequestValidationException
    {
        if (annOptions != null)
            return annOptions;

        Map<String, String> options = getMap(ANN_OPTIONS);

        return options == null
               ? ANNOptions.NONE
               : ANNOptions.fromMap(options);
    }

    public BM25Options parseBM25Options()
    {
        Map<String, String> options = getMap(BM25_OPTIONS);
        return options == null ? BM25Options.NONE : BM25Options.fromMap(options);
    }

    /**
     * @return {@code true} if these options contain ANN options, {@code false} otherwise
     */
    public boolean hasANNOptions()
    {
        return properties.containsKey(ANN_OPTIONS);
    }

    /**
     * Returns these options for the read of the facets of a query, which isn't ordered. The indexes that the query has to
     * use can be those that order it, so they aren't required for the facets.
     */
    SelectOptions forFacets()
    {
        SelectOptions options = new SelectOptions();
        options.properties.putAll(properties);
        options.properties.remove(ANN_OPTIONS);
        options.properties.remove(BM25_OPTIONS);
        options.properties.remove(INCLUDED_INDEXES);
        return options;
    }

    /**
     * Parse the {@link IndexHints}, performing query-independent validation. Query-dependent validation should be done
     * later, when the query plan is built, by calling {@link IndexHints#validate(Index.QueryPlan)}.
     *
     * @return the parsed index hints, {@link IndexHints#NONE} if no hints are present, or they are empty
     * @throws InvalidRequestException if the index hints are invalid
     */
    public IndexHints parseIndexHints(TableMetadata table, IndexRegistry indexRegistry) throws RequestValidationException
    {
        Set<QualifiedName> included = getQualifiedNames(INCLUDED_INDEXES);
        Set<QualifiedName> excluded = getQualifiedNames(EXCLUDED_INDEXES);
        return IndexHints.fromCQLNames(included, excluded, table, indexRegistry);
    }

    public OptimizerOptions parseOptimizerOptions()
    {
        Map<String, String> options = getMap(OPTIMIZER_OPTIONS);
        return options == null
               ? OptimizerOptions.NONE
               : OptimizerOptions.fromMap(options);
    }
}
