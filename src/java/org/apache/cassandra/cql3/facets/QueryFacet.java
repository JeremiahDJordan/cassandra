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
import java.util.Collections;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.Relation;
import org.apache.cassandra.cql3.VariableSpecifications;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.cql3.restrictions.Restriction;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.guardrails.Threshold;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * Counts the rows that match each of the given conditions.
 */
public final class QueryFacet extends Facet
{
    private static final String DEFAULT_NAME = "queries";

    private final TableMetadata table;
    private final List<Condition> conditions;
    private final IndexHints indexHints;

    private QueryFacet(String name, TableMetadata table, List<Condition> conditions, IndexHints indexHints)
    {
        super(name);
        this.table = table;
        this.conditions = conditions;
        this.indexHints = indexHints;
    }

    @Override
    void addColumnsTo(Set<ColumnMetadata> columns)
    {
        for (Condition condition : conditions)
            condition.root.addColumnsTo(columns);
    }

    @Override
    void addFunctionsTo(List<Function> functions)
    {
        for (Condition condition : conditions)
            condition.root.addFunctionsTo(functions);
    }

    @Override
    Counter newCounter(QueryOptions options, Threshold.GuardedCounter size)
    {
        IndexRegistry indexRegistry = IndexRegistry.obtain(table);
        List<RowFilter.FilterElement> filters = new ArrayList<>(conditions.size());
        for (Condition condition : conditions)
            filters.add(condition.root.toFilter(indexRegistry, options, indexHints));
        return new QueryCounter(table, conditions, filters);
    }

    private static final class Condition
    {
        private final Element root;
        private final String text;

        private Condition(Element root, String text)
        {
            this.root = root;
            this.text = text;
        }
    }

    /**
     * A node of the tree of a condition. Each relation is a restriction of its own, so that primary key columns can be
     * anywhere in the tree.
     */
    private static final class Element
    {
        private final boolean isDisjunction;
        private final List<Restriction> restrictions = new ArrayList<>();
        private final List<Element> children = new ArrayList<>();

        private Element(WhereClause.ExpressionElement element,
                        TableMetadata table,
                        VariableSpecifications boundNames,
                        IndexRegistry indexRegistry,
                        IndexHints indexHints)
        {
            this.isDisjunction = element.isDisjunction();
            checkTrue(element.expressions().isEmpty(), "Custom index expressions are not supported in a facet: %s", element);
            for (Relation relation : element.relations())
            {
                checkFalse(relation.onToken(), "Unsupported condition in a facet: %s", relation);
                Restriction restriction = relation.toRestriction(table, boundNames, indexRegistry, indexHints);
                checkFalse(relation.operator().isNullPredicate() && restriction.getFirstColumn().isPrimaryKeyColumn(),
                           "Unsupported condition in a facet: %s", relation);
                if (relation.operator().requiresIndex() && !restriction.hasSupportingIndex(indexRegistry, indexHints))
                {
                    String hint = SingleColumnRestriction.LikeRestriction.counterpartHint(relation.operator(), restriction.getFirstColumn());
                    throw invalidRequest("The condition %s in a facet needs an index that supports it%s",
                                         relation, hint.isEmpty() ? "" : "." + hint);
                }
                restrictions.add(restriction);
            }
            for (WhereClause.ContainerElement operation : element.operations())
                children.add(new Element(operation, table, boundNames, indexRegistry, indexHints));
        }

        private void addColumnsTo(Set<ColumnMetadata> columns)
        {
            for (Restriction restriction : restrictions)
                columns.addAll(restriction.getColumnDefs());
            for (Element child : children)
                child.addColumnsTo(columns);
        }

        private void addFunctionsTo(List<Function> functions)
        {
            for (Restriction restriction : restrictions)
                restriction.addFunctionsTo(functions);
            for (Element child : children)
                child.addFunctionsTo(functions);
        }

        private RowFilter.FilterElement toFilter(IndexRegistry indexRegistry, QueryOptions options, IndexHints indexHints)
        {
            List<RowFilter.FilterElement> filters = new ArrayList<>(restrictions.size() + children.size());
            for (Restriction restriction : restrictions)
            {
                RowFilter.Builder builder = RowFilter.builder(indexRegistry, indexHints);
                restriction.addToRowFilter(builder, indexRegistry, options, ANNOptions.NONE, indexHints);
                filters.add(builder.build().root());
            }
            for (Element child : children)
                filters.add(child.toFilter(indexRegistry, options, indexHints));
            return new RowFilter.FilterElement(isDisjunction, Collections.emptyList(), filters);
        }
    }

    private static final class QueryCounter extends Counter
    {
        private final TableMetadata table;
        private final List<Condition> conditions;
        private final List<RowFilter.FilterElement> filters;
        private final long[] rows;

        private QueryCounter(TableMetadata table, List<Condition> conditions, List<RowFilter.FilterElement> filters)
        {
            this.table = table;
            this.conditions = conditions;
            this.filters = filters;
            this.rows = new long[filters.size()];
        }

        @Override
        void add(DecoratedKey key, ByteBuffer[] keyComponents, Row staticRow, @Nullable Row row, long nowInSec)
        {
            for (int i = 0; i < rows.length; i++)
            {
                if (filters.get(i).isSatisfiedBy(table, key, row, staticRow, nowInSec))
                    rows[i]++;
            }
        }

        @Override
        int numFilteredValues()
        {
            int result = 0;
            for (RowFilter.FilterElement filter : filters)
                result += filter.numFilteredValues();
            return result;
        }

        @Override
        List<Bucket> buckets()
        {
            List<Bucket> buckets = new ArrayList<>(rows.length);
            for (int i = 0; i < rows.length; i++)
                buckets.add(Bucket.ofText(conditions.get(i).text, rows[i]));
            buckets.sort((a, b) -> Long.compare(b.count, a.count));
            return buckets;
        }
    }

    public static final class Raw extends Facet.Raw
    {
        private final List<WhereClause> conditions = new ArrayList<>();
        private final List<ColumnIdentifier> aliases = new ArrayList<>();

        public void add(WhereClause condition, @Nullable ColumnIdentifier alias)
        {
            conditions.add(condition);
            aliases.add(alias);
        }

        @Override
        Facet prepare(TableMetadata table, VariableSpecifications boundNames, IndexHints indexHints)
        {
            IndexRegistry indexRegistry = IndexRegistry.obtain(table);
            List<Condition> prepared = new ArrayList<>(conditions.size());
            for (int i = 0; i < conditions.size(); i++)
            {
                WhereClause condition = conditions.get(i);
                checkFalse(condition.root().exists(WhereClause.NotElement.class::isInstance), "NOT around conditions is not supported in a facet: %s", condition);
                checkFalse(condition.root().exists(WhereClause.ElementsElement.class::isInstance), WhereClause.ElementsElement.NOT_SUPPORTED, condition);
                Element root = new Element(condition.root(), table, boundNames, indexRegistry, indexHints);
                prepared.add(new Condition(root, aliases.get(i) == null ? condition.toCQLString() : aliases.get(i).toString()));
            }
            return new QueryFacet(name(DEFAULT_NAME), table, prepared, indexHints);
        }
    }
}
