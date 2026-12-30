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

package org.apache.cassandra.index.sai.json;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.Operator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;

/**
 * Turns a filter into conditions on the keys of a segment. All documents that match the filter match all conditions; others can too, so each
 * row that is found has to be tested.
 */
final class FilterConditions
{
    /** The one that stands for the partition key. */
    private static final String ID_PATH = "_id";

    @Nullable
    private final List<SegmentCondition> cut;
    private boolean isComplete = true;
    final List<SegmentCondition> conditions = new ArrayList<>();

    FilterConditions(Filter filter, Set<String> patternPaths, SearchLimit work)
    {
        this(filter, patternPaths, work, null);
    }

    FilterConditions(Filter filter, Set<String> patternPaths, SearchLimit work, @Nullable List<SegmentCondition> cut)
    {
        this.cut = cut;
        add(filter, patternPaths, work, conditions);
        conditions.sort(SegmentCondition.CHEAPEST_FIRST);
    }

    boolean isExact()
    {
        if (!isComplete)
            return false;
        for (SegmentCondition condition : conditions)
        {
            if (!condition.isExact())
                return false;
        }
        return true;
    }

    /**
     * @param patternPaths those that have the keys for patterns
     * @param work of the search
     * @return the conditions, none when the filter says nothing that the keys know
     */
    static List<SegmentCondition> of(Filter filter, Set<String> patternPaths, SearchLimit work)
    {
        return new FilterConditions(filter, patternPaths, work).conditions;
    }

    private void add(Filter filter, Set<String> patternPaths, SearchLimit work, List<SegmentCondition> conditions)
    {
        switch (filter.kind())
        {
            case AND:
                for (Filter member : ((Filter.Group) filter).members())
                    add(member, patternPaths, work, conditions);
                break;
            case OR:
                addUnion(((Filter.Group) filter).members(), patternPaths, work, conditions);
                break;
            case CONDITION:
                Filter.Condition condition = (Filter.Condition) filter;
                if (condition.path().equals(ID_PATH))
                    isComplete = false;
                else
                    add(condition, patternPaths, work, conditions);
                break;
            case TEXT:
                // Both the matcher and the lists use full analyzed words, even for prefixes. Both omit words over the byte limit.
                Filter.TextMatch match = (Filter.TextMatch) filter;
                SegmentCondition words = SegmentCondition.text(match.query(), work);
                conditions.add(match.isNegated() ? SegmentCondition.not(words) : words);
                break;
            case PHRASE:
                // the index knows only which documents have all words
                isComplete = false;
                Filter.PhraseMatch phrase = (Filter.PhraseMatch) filter;
                if (!phrase.isNegated())
                    conditions.add(SegmentCondition.text(phrase.phrase().words(), work));
                break;
            case NOTHING:
                isComplete = false;
                break;
            case EVERY_DOCUMENT:
                break;
            default:
                throw new IllegalArgumentException("Unknown kind of filter: " + filter.kind());
        }
    }

    private void addUnion(List<Filter> filters, Set<String> patternPaths, SearchLimit work, List<SegmentCondition> conditions)
    {
        List<SegmentCondition> members = new ArrayList<>(filters.size());
        for (Filter filter : filters)
        {
            FilterConditions ofMember = new FilterConditions(filter, patternPaths, work, cut);
            isComplete &= ofMember.isComplete;
            if (ofMember.conditions.isEmpty())
                return;
            members.add(SegmentCondition.intersection(ofMember.conditions, work));
        }
        conditions.add(SegmentCondition.union(members));
    }

    private void add(Filter.Condition condition, Set<String> patternPaths, SearchLimit work, List<SegmentCondition> conditions)
    {
        String path = condition.path();
        List<JsonValue> literals = condition.literals();
        switch (condition.operator())
        {
            case EQ:
            case IN:
                if (literals.size() == 1 && literals.get(0).isContainer())
                    conditions.addAll(SegmentCondition.isContainer(path, literals.get(0)));
                else
                    conditions.add(anyOf(path, literals, work));
                break;
            case NE:
            case NOT_IN:
                addNegation(anyOf(path, literals, work), conditions);
                break;
            case ALL:
                for (JsonValue literal : literals)
                    conditions.add(cut == null || literal.isContainer() ? SegmentCondition.contains(path, literal)
                                                                        : SegmentCondition.anyOf(path, List.of(literal), work, cut));
                break;
            case EXISTS:
                conditions.add(SegmentCondition.exists(path));
                break;
            case NOT_EXISTS:
                addNegation(SegmentCondition.exists(path), conditions);
                break;
            case SIZE:
                conditions.add(hasLength(condition));
                break;
            case NOT_SIZE:
                addNegation(hasLength(condition), conditions);
                break;
            case ELEM_MATCH:
                conditions.add(elementInRange(condition, work));
                break;
            case NOT_ELEM_MATCH:
                addNegation(elementInRange(condition, work), conditions);
                break;
            case LIKE:
            case FUZZY:
            case REGEXP:
                conditions.add(SegmentCondition.matching(path, condition.pattern(), patternPaths.contains(path), work));
                break;
            case GEO_WITHIN:
                conditions.add(SegmentCondition.withinArea(path, condition.area(), work));
                break;
            case NOT_ALL:
            case NOT_LIKE:
            case NOT_FUZZY:
            case NOT_REGEXP:
                isComplete = false;
                break;
            default:
                addRange(range(path, condition.operator(), literals.get(0), work), conditions);
        }
    }

    private void addNegation(SegmentCondition condition, List<SegmentCondition> conditions)
    {
        if (condition.isExact())
            conditions.add(SegmentCondition.not(condition));
        else
            isComplete = false;
    }

    private SegmentCondition anyOf(String path, List<JsonValue> literals, SearchLimit work)
    {
        List<SegmentCondition> members = new ArrayList<>();
        List<JsonValue> values = new ArrayList<>(literals.size());
        for (JsonValue literal : literals)
        {
            // elements that are containers are not looked at
            if (literal.isContainer())
                members.add(SegmentCondition.isContainer(path, literal).get(0));
            else
                values.add(literal);
        }
        // the keys of one condition are looked up in one go, and their rows are marked together
        if (!values.isEmpty())
            members.add(SegmentCondition.anyOf(path, values, work, cut));
        return members.size() == 1 ? members.get(0) : SegmentCondition.union(members);
    }

    private static SegmentCondition hasLength(Filter.Condition condition)
    {
        // no array is longer than the greatest int
        return SegmentCondition.hasLength(condition.path(), (int) Math.min(condition.size(), Integer.MAX_VALUE));
    }

    private SegmentCondition elementInRange(Filter.Condition condition, SearchLimit work)
    {
        JsonValue from = null;
        JsonValue to = null;
        boolean includesFrom = false;
        boolean includesTo = false;
        for (int i = 0; i < condition.ranges().size(); i++)
        {
            Operator operator = condition.ranges().get(i);
            if (operator.isLowerBound())
            {
                from = condition.literals().get(i);
                includesFrom = operator == Operator.GTE;
            }
            else
            {
                to = condition.literals().get(i);
                includesTo = operator == Operator.LTE;
            }
        }
        return SegmentCondition.elementInRange(condition.path(), from, includesFrom, to, includesTo, work, cut);
    }

    private SegmentCondition range(String path, Operator operator, JsonValue bound, SearchLimit work)
    {
        switch (operator)
        {
            case GT:
                return SegmentCondition.range(path, bound, false, null, false, work, cut);
            case GTE:
                return SegmentCondition.range(path, bound, true, null, false, work, cut);
            case LT:
                return SegmentCondition.range(path, null, false, bound, false, work, cut);
            case LTE:
                return SegmentCondition.range(path, null, false, bound, true, work, cut);
            default:
                throw new IllegalArgumentException("Not a range: " + operator);
        }
    }

    private static void addRange(SegmentCondition range, List<SegmentCondition> conditions)
    {
        for (int i = 0; i < conditions.size(); i++)
        {
            if (conditions.get(i).canIntersect(range))
            {
                conditions.set(i, conditions.get(i).intersection(range));
                return;
            }
        }
        conditions.add(range);
    }

    /**
     * @return the conditions, or if there are none, that there is a document
     */
    static List<SegmentCondition> orAnyDocument(List<SegmentCondition> conditions)
    {
        return conditions.isEmpty() ? Collections.singletonList(SegmentCondition.isDocument()) : conditions;
    }
}
