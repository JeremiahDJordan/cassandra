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

package org.apache.cassandra.cql3;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.cassandra.cql3.restrictions.GeoRestriction;
import org.apache.cassandra.cql3.restrictions.Restriction;
import org.apache.cassandra.cql3.statements.Bound;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.marshal.AbstractGeometricType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.sai.geo.GeoText;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * A relation that is a function of a column with a place, such as {@code GEO_WITHIN(column, polygon)}.
 */
public abstract class GeoRelation extends Relation
{
    public static final String TEXT_REQUIRES_INDEX_MESSAGE =
    "%s on the text column %s requires a storage-attached index with the option 'geo_format'";

    protected final ColumnIdentifier entity;
    protected final boolean isNegated;

    protected GeoRelation(ColumnIdentifier entity, boolean isNegated)
    {
        this.entity = entity;
        this.isNegated = isNegated;
    }

    /**
     * @return the relation that this one is without {@code NOT}, with it
     */
    public abstract GeoRelation negated();

    protected String toCQLString(String condition)
    {
        return isNegated ? "NOT (" + condition + ')' : condition;
    }

    /**
     * @return the CQL function
     */
    public abstract String function();

    public boolean isOnGeometry(TableMetadata table)
    {
        ColumnMetadata column = table.getExistingColumn(entity);
        return column.type.unwrap() instanceof AbstractGeometricType || GeoText.hasPlaces(table, column);
    }

    protected Restriction newGeoRestriction(TableMetadata table,
                                            VariableSpecifications boundNames,
                                            GeoRestriction.Kind kind,
                                            List<Term.Raw> arguments)
    {
        ColumnMetadata column = table.getExistingColumn(entity);
        boolean isText = GeoText.isText(column.type.unwrap());
        if (!(isText ? kind.isSupportedOnText() : kind.isSupportedOn(column.type.unwrap())))
            throw invalidRequest("%s is only supported on %s columns, and %s has type %s",
                                 function(), kind.columnTypes(), column.name, column.type.asCQL3Type());
        if (column.isPrimaryKeyColumn())
            throw invalidRequest("%s is not supported on the PRIMARY KEY column %s", function(), column.name);
        if (isText && !GeoText.hasPlaces(table, column))
            throw invalidRequest(TEXT_REQUIRES_INDEX_MESSAGE, function(), column.name);

        List<Term> terms = new ArrayList<>(arguments.size());
        for (int i = 0; i < arguments.size(); i++)
            terms.add(toTerm(Collections.singletonList(kind.argument(column, i)), arguments.get(i), table.keyspace, boundNames));
        return new GeoRestriction(column, kind, terms, isNegated);
    }

    public Term.Raw getValue()
    {
        throw invalidRequest("%s cannot be used with the %s function", operator(), function());
    }

    public List<? extends Term.Raw> getInValues()
    {
        return null;
    }

    @Override
    protected Restriction newSliceRestriction(TableMetadata table, VariableSpecifications boundNames, Bound bound, boolean inclusive)
    {
        throw invalidRequest("%s cannot be used with the %s function", operator(), function());
    }

    @Override
    protected Restriction newEQRestriction(TableMetadata table, VariableSpecifications boundNames, IndexRegistry indexRegistry, IndexHints indexHints)
    {
        throw invalidRequest("%s cannot be used with the %s function", operator(), function());

    }

    @Override
    protected Restriction newNEQRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw invalidRequest("%s cannot be used with the %s function", operator(), function());
    }

    @Override
    protected Restriction newContainsRestriction(TableMetadata table, VariableSpecifications boundNames, boolean isKey)
    {
        throw invalidRequest("%s cannot be used with the %s function", operator(), function());
    }

    @Override
    protected Restriction newNotContainsRestriction(TableMetadata table, VariableSpecifications boundNames, boolean isKey)
    {
        throw invalidRequest("%s cannot be used with the %s function", operator(), function());
    }

    @Override
    protected Restriction newContainsElementRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw invalidRequest("%s cannot be used with the %s function", operator(), function());
    }

    @Override
    protected Restriction newINRestriction(TableMetadata table, VariableSpecifications boundNames, IndexRegistry indexRegistry, IndexHints indexHints)
    {
        throw invalidRequest("%s cannot be used with the %s function", operator(), function());
    }

    @Override
    protected Restriction newNotINRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw invalidRequest("%s cannot be used with the %s function", operator(), function());
    }

    @Override
    protected Restriction newIsNotRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw invalidRequest("%s cannot be used with the %s function", operator(), function());
    }

    @Override
    protected Restriction newLikeRestriction(TableMetadata table, VariableSpecifications boundNames, Operator operator)
    {
        throw invalidRequest("%s cannot be used with the %s function", operator(), function());
    }

    @Override
    protected Restriction newAnnRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw invalidRequest("%s cannot be used with the %s function", operator(), function());
    }

    @Override
    protected Restriction newBm25Restriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw invalidRequest("%s cannot be used with the %s function", operator(), function());
    }

    @Override
    protected Restriction newAnalyzerMatchesRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw invalidRequest("%s cannot be used with the %s function", operator(), function());
    }

    @Override
    protected Term toTerm(List<? extends ColumnSpecification> receivers,
                          Term.Raw raw,
                          String keyspace,
                          VariableSpecifications boundNames) throws InvalidRequestException
    {
        Term term = raw.prepare(keyspace, receivers.get(0));
        term.collectMarkerSpecification(boundNames);
        return term;
    }
}
