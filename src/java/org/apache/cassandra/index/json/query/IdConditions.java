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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.ValuePath;

/**
 * The conditions on {@code _id} of an expression, with their literals converted to the type of the partition key.
 * <p>
 * Immutable, and safe to share as long as the position of the keys is not changed: a caller that reads one uses a
 * duplicate.
 */
public final class IdConditions
{
    // by identity: conditions are not compared, and must be the instances of this expression
    private final Map<Filter.Condition, Set<ByteBuffer>> keys;
    private final Map<Filter.Condition, IdValue> bounds;
    private final QueryExpression expression;
    @Nullable
    private final IdType type;
    @Nullable
    private final Set<ByteBuffer> restriction;

    /**
     * Converts every literal, also those of a part of the filter that does not change the result.
     *
     * @param type of {@code _id}, with the length limit of the numbers of the expression, or {@code null} if the
     * partition key has several columns: {@code _id} is not accepted
     */
    public IdConditions(QueryExpression expression, @Nullable IdType type) throws InvalidExpressionException
    {
        if (type != null && type.maxNumberLength() != expression.maxNumberLength())
            throw new IllegalArgumentException("The type of _id and the expression have different number lengths");
        this.expression = expression;
        this.type = type;
        if (type == null && expression.usesId())
            throw InvalidExpressionException.at(expression.idPath(), "_id is not accepted on a table whose partition " +
                                                                     "key has several columns");
        List<Filter.Condition> conditions = expression.idConditions();
        if (conditions.isEmpty())
        {
            this.keys = Collections.emptyMap();
            this.bounds = Collections.emptyMap();
        }
        else
        {
            this.keys = new IdentityHashMap<>();
            this.bounds = new IdentityHashMap<>();
            for (int i = 0; i < conditions.size(); i++)
            {
                Filter.Condition condition = conditions.get(i);
                ValuePath path = expression.idConditionPath(i);
                if (condition.operator().isRange() || condition.operator().isNegatedRange())
                    bounds.put(condition, type.bound(condition.literals().get(0), path));
                else
                    keys.put(condition, convert(condition, type, path));
            }
        }
        restriction = restriction(expression.filter());
    }

    /**
     * @param filter of conditions of the other
     */
    private IdConditions(IdConditions other, Filter filter)
    {
        this.keys = other.keys;
        this.bounds = other.bounds;
        this.expression = other.expression.withFilter(filter);
        this.type = other.type;
        this.restriction = restriction(filter);
    }

    private IdConditions(IdConditions other, QueryExpression expression)
    {
        this.keys = other.keys;
        this.bounds = other.bounds;
        this.expression = expression;
        this.type = other.type;
        this.restriction = other.restriction;
    }

    private static Set<ByteBuffer> convert(Filter.Condition condition, IdType type, ValuePath path)
    throws InvalidExpressionException
    {
        boolean isList = condition.operator() == Operator.IN || condition.operator() == Operator.NOT_IN;
        List<JsonValue> literals = condition.literals();
        Set<ByteBuffer> keys = new LinkedHashSet<>();
        for (int i = 0; i < literals.size(); i++)
        {
            ByteBuffer key = type.key(literals.get(i), isList ? path.element(i) : path);
            if (key.hasRemaining())
                keys.add(key);
        }
        return Collections.unmodifiableSet(keys);
    }

    public QueryExpression expression()
    {
        return expression;
    }

    /**
     * @return the type with which the literals were converted, or {@code null} if the partition key has several columns
     */
    @Nullable
    public IdType type()
    {
        return type;
    }

    /**
     * @param condition one of {@link QueryExpression#idConditions}, with an equality or a list, negated or not
     * @return the serialized keys that the literals give, each once, in the order in which they are written. Empty when
     * no key can be equal to a literal
     */
    public Set<ByteBuffer> keys(Filter.Condition condition)
    {
        return known(keys.get(condition));
    }

    /**
     * @param condition one of {@link QueryExpression#idConditions}, with a range
     */
    public IdValue bound(Filter.Condition condition)
    {
        return known(bounds.get(condition));
    }

    private static <T> T known(@Nullable T converted)
    {
        if (converted == null)
            throw new IllegalArgumentException("Not a condition on _id of this expression, or not of this kind");
        return converted;
    }

    /**
     * @return the serialized keys of the only rows that the filter can accept, each once, or {@code null} when it does
     * not name them: only equalities and {@code $in} that every row must satisfy do. The rest of the filter still
     * applies to these rows. Empty when no row can match: the filter matches nothing, or the keys contradict each other
     */
    @Nullable
    public Set<ByteBuffer> restriction()
    {
        return restriction;
    }

    /**
     * Takes the equalities and {@code $in} on {@code _id} for conditions that no row satisfies. Each row that only the whole filter accepts has one of the
     * keys that they name.
     *
     * @param named gets these serialized keys
     * @return the conditions of the other rows, or this when the filter names no keys
     */
    public IdConditions withoutNamedKeys(Set<ByteBuffer> named)
    {
        if (keys.isEmpty())
            return this;
        Filter rest = withoutNamedKeys(expression.filter(), named);
        return rest == expression.filter() ? this : new IdConditions(this, rest);
    }

    public IdConditions withFirstOfSort()
    {
        return new IdConditions(this, expression.withFirstOfSort());
    }

    public IdConditions withoutFilter()
    {
        return new IdConditions(this, Filter.EVERY_DOCUMENT);
    }

    private Filter withoutNamedKeys(Filter filter, Set<ByteBuffer> named)
    {
        if (namesKeys(filter))
        {
            named.addAll(keys.get(filter));
            return Filter.NOTHING;
        }
        if (filter.kind() != Filter.Kind.AND && filter.kind() != Filter.Kind.OR)
            return filter;

        List<Filter> members = ((Filter.Group) filter).members();
        List<Filter> rest = new ArrayList<>();
        Set<ByteBuffer> ofMembers = new LinkedHashSet<>();
        Set<ByteBuffer> required = null;
        for (Filter member : members)
        {
            Set<ByteBuffer> ofMember = new LinkedHashSet<>();
            Filter restOfMember = withoutNamedKeys(member, ofMember);
            if (restOfMember.kind() != Filter.Kind.NOTHING)
                rest.add(restOfMember);
            else if (filter.kind() == Filter.Kind.AND && (required == null || ofMember.size() < required.size()))
                required = ofMember;
            ofMembers.addAll(ofMember);
        }
        // every row has one of these, so the other members don't add any
        named.addAll(required == null ? ofMembers : required);
        if (required != null || rest.isEmpty())
            return Filter.NOTHING;
        if (rest.equals(members))
            return filter;
        return rest.size() == 1 ? rest.get(0) : new Filter.Group(filter.kind(), rest);
    }

    private boolean namesKeys(Filter filter)
    {
        // nothing for a condition on another path
        if (filter.kind() != Filter.Kind.CONDITION || !keys.containsKey(filter))
            return false;
        Operator operator = ((Filter.Condition) filter).operator();
        return operator == Operator.EQ || operator == Operator.IN;
    }

    @Nullable
    private Set<ByteBuffer> restriction(Filter filter)
    {
        if (filter.kind() == Filter.Kind.NOTHING)
            return Collections.emptySet();
        if (keys.isEmpty())
            return null;
        List<Set<ByteBuffer>> all = new ArrayList<>();
        collectRestrictions(filter, all);
        if (all.isEmpty())
            return null;
        Set<ByteBuffer> intersection = new LinkedHashSet<>(all.get(0));
        for (int i = 1; i < all.size(); i++)
            intersection.retainAll(all.get(i));
        return Collections.unmodifiableSet(intersection);
    }

    private void collectRestrictions(Filter filter, List<Set<ByteBuffer>> all)
    {
        if (filter.kind() == Filter.Kind.AND)
        {
            for (Filter member : ((Filter.Group) filter).members())
                collectRestrictions(member, all);
        }
        else if (namesKeys(filter))
        {
            all.add(keys.get(filter));
        }
    }
}
