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

import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.ValuePath;

/**
 * What a query asks of the index.
 */
public final class QueryExpression
{
    private final Filter filter;
    @Nullable
    private final ObjectValue rawFilter;
    @Nullable
    private final SortOrder sort;
    @Nullable
    private final ValuePath idPath;
    private final List<Filter.Condition> idConditions;
    private final List<ValuePath> idConditionPaths;
    private final int maxNumberLength;
    private final boolean tracksTotal;
    private final boolean hasRepeatedConditions;

    /**
     * @param rawFilter the original {@code filter} object as parsed from the expression, or {@code null} when absent
     * @param sort the order of the result, or {@code null} for that of the tokens
     * @param idPath the first place in the expression where {@code _id} is, or {@code null}
     * @param idConditions kept, and must not change
     * @param idConditionPaths the place of the operand of each of them; kept, and must not change
     * @param maxNumberLength the characters above which a number is unrepresentable, with which it was parsed
     * @param tracksTotal whether the number of all matches is wanted with the first page
     * @param hasRepeatedConditions whether the filter lacks some of the {@code rawFilter} that the order or others of its conditions demand
     */
    QueryExpression(Filter filter,
                    @Nullable ObjectValue rawFilter,
                    @Nullable SortOrder sort,
                    @Nullable ValuePath idPath,
                    List<Filter.Condition> idConditions,
                    List<ValuePath> idConditionPaths,
                    int maxNumberLength,
                    boolean tracksTotal,
                    boolean hasRepeatedConditions)
    {
        this.filter = filter;
        this.rawFilter = rawFilter;
        this.sort = sort;
        this.idPath = idPath;
        this.idConditions = Collections.unmodifiableList(idConditions);
        this.idConditionPaths = idConditionPaths;
        this.maxNumberLength = maxNumberLength;
        this.tracksTotal = tracksTotal;
        this.hasRepeatedConditions = hasRepeatedConditions;
    }

    QueryExpression withFirstOfSort()
    {
        return new QueryExpression(filter, rawFilter, sort.onlyFirst(), idPath, idConditions, idConditionPaths, maxNumberLength, tracksTotal, hasRepeatedConditions);
    }

    /**
     * @param filter of conditions of this expression
     */
    public QueryExpression withFilter(Filter filter)
    {
        return new QueryExpression(filter, rawFilter, sort, idPath, idConditions, idConditionPaths, maxNumberLength, tracksTotal, hasRepeatedConditions);
    }

    /**
     * @return the paths, the operators and the order, without the values, which are user data
     */
    @Override
    public String toString()
    {
        return sort == null ? filter.toString() : filter + " ORDER BY " + sort;
    }

    public Filter filter()
    {
        return filter;
    }

    /**
     * @return the original {@code filter} object from the parsed expression, or {@code null} when absent
     */
    @Nullable
    public ObjectValue rawFilter()
    {
        return rawFilter;
    }

    /**
     * @return the order of the result, or {@code null} for that of the tokens
     */
    @Nullable
    public SortOrder sort()
    {
        return sort;
    }

    /**
     * @return whether the number of all rows that match is wanted with the first page
     */
    public boolean tracksTotal()
    {
        return tracksTotal;
    }

    /**
     * @return whether {@link #filter} can keep other documents than {@link #rawFilter} by itself, and only the same ones with the order
     */
    public boolean hasRepeatedConditions()
    {
        return hasRepeatedConditions;
    }

    /**
     * @return whether the filter has an operator on {@code _id} as it is written, also one that is not in
     * {@link #filter} because it does not change the result
     */
    public boolean usesId()
    {
        return idPath != null;
    }

    /**
     * @return the conditions on {@code _id} that have literals, in the order in which they are written, each with the
     * operator that it has once {@code $not} is pushed down. Those of {@link #filter} are among them, the same
     * instances; the others are in a part that does not change the result, and their literals must be valid too
     */
    public List<Filter.Condition> idConditions()
    {
        return idConditions;
    }

    /**
     * @return the characters above which a number is unrepresentable, in the expression and in the documents it is
     * compared with
     */
    public int maxNumberLength()
    {
        return maxNumberLength;
    }

    @Nullable
    ValuePath idPath()
    {
        return idPath;
    }

    /**
     * @param position in {@link #idConditions}
     * @return the place in the expression of the literal, or of the list of them
     */
    ValuePath idConditionPath(int position)
    {
        return idConditionPaths.get(position);
    }
}
