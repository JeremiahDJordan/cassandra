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

import java.util.List;
import java.util.Objects;

import org.apache.cassandra.cql3.restrictions.GeoRestriction;
import org.apache.cassandra.cql3.restrictions.Restriction;
import org.apache.cassandra.schema.TableMetadata;

/**
 * {@code GEO_WITHIN(column, polygon)} or {@code GEO_WITHIN_BOX(column, southwest, northeast)}.
 */
public final class GeoWithinRelation extends GeoRelation
{
    private final GeoRestriction.Kind kind;
    private final List<Term.Raw> arguments;

    private GeoWithinRelation(ColumnIdentifier entity, GeoRestriction.Kind kind, List<Term.Raw> arguments)
    {
        super(entity);
        this.kind = kind;
        this.arguments = arguments;
        this.relationType = Operator.GEO;
    }

    public static GeoWithinRelation polygon(ColumnIdentifier entity, Term.Raw polygon)
    {
        return new GeoWithinRelation(entity, GeoRestriction.Kind.WITHIN_POLYGON, List.of(polygon));
    }

    public static GeoWithinRelation box(ColumnIdentifier entity, Term.Raw southwest, Term.Raw northeast)
    {
        return new GeoWithinRelation(entity, GeoRestriction.Kind.WITHIN_BOX, List.of(southwest, northeast));
    }

    @Override
    public String function()
    {
        return kind.function;
    }

    @Override
    protected Restriction newGeoRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        return newGeoRestriction(table, boundNames, kind, arguments);
    }

    @Override
    public Relation renameIdentifier(ColumnIdentifier from, ColumnIdentifier to)
    {
        return entity.equals(from) ? new GeoWithinRelation(to, kind, arguments) : this;
    }

    @Override
    public String toCQLString()
    {
        StringBuilder builder = new StringBuilder(function()).append('(').append(entity.toCQLString());
        for (Term.Raw argument : arguments)
            builder.append(", ").append(argument);
        return builder.append(')').toString();
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(kind, entity, arguments);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;

        if (!(o instanceof GeoWithinRelation))
            return false;

        GeoWithinRelation that = (GeoWithinRelation) o;
        return kind == that.kind && entity.equals(that.entity) && arguments.equals(that.arguments);
    }
}
