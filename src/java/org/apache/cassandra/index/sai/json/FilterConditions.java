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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.Operator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.TextQuery;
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
    @Nullable
    private DividedRows divided;
    final List<SegmentCondition> conditions = new ArrayList<>();

    /**
     * @param patternPaths those that have the keys for patterns
     * @param merged the index if a segment can have only a part of a document, else {@code null}
     * @param work of the search
     */
    FilterConditions(Filter filter, Set<String> patternPaths, @Nullable JsonIndex merged, SearchLimit work)
    {
        this(filter, patternPaths, merged, work, null);
    }

    /**
     * @param cut gets the conditions on strings that are longer than their keys, {@code null} if the caller doesn't need them
     */
    FilterConditions(Filter filter, Set<String> patternPaths, SearchLimit work, @Nullable List<SegmentCondition> cut)
    {
        this(filter, patternPaths, null, work, cut);
    }

    FilterConditions(Filter filter, Set<String> patternPaths, @Nullable JsonIndex merged, SearchLimit work, @Nullable List<SegmentCondition> cut)
    {
        this.cut = cut;
        add(filter, patternPaths, merged, work, conditions);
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
     * @return whether each document that matches has a value outside the key, as far as the conditions tell. An update that only deletes values gives a document, too, which has
     * the columns of the key
     */
    static boolean needsValue(Filter filter, JsonIndex merged, SearchLimit work)
    {
        switch (filter.kind())
        {
            case AND:
                for (Filter member : ((Filter.Group) filter).members())
                {
                    if (needsValue(member, merged, work))
                        return true;
                }
                return false;
            case OR:
                for (Filter member : ((Filter.Group) filter).members())
                {
                    if (!needsValue(member, merged, work))
                        return false;
                }
                return true;
            case CONDITION:
                if (merged.isOfKey(((Filter.Condition) filter).segments()))
                    return false;
                break;
            case TEXT:
                if (merged.hasPathOfKey(((Filter.TextMatch) filter).query()))
                    return false;
                break;
            case PHRASE:
                if (merged.hasPathOfKey(((Filter.PhraseMatch) filter).phrase().words()))
                    return false;
                break;
            default:
                return false;
        }
        for (SegmentCondition condition : new FilterConditions(filter, merged.patternPaths(), merged, work).conditions)
        {
            if (condition.needsValue())
                return true;
        }
        return false;
    }

    /**
     * @param patternPaths those that have the keys for patterns
     * @param work of the search
     * @return the conditions, none when the filter says nothing that the keys know
     */
    static List<SegmentCondition> of(Filter filter, Set<String> patternPaths, SearchLimit work)
    {
        return new FilterConditions(filter, patternPaths, null, work).conditions;
    }

    private void add(Filter filter, Set<String> patternPaths, @Nullable JsonIndex merged, SearchLimit work, List<SegmentCondition> conditions)
    {
        switch (filter.kind())
        {
            case AND:
                for (Filter member : ((Filter.Group) filter).members())
                    add(member, patternPaths, merged, work, conditions);
                break;
            case OR:
                addUnion(((Filter.Group) filter).members(), patternPaths, merged, work, conditions);
                break;
            case CONDITION:
                Filter.Condition condition = (Filter.Condition) filter;
                if (condition.path().equals(ID_PATH))
                    isComplete = false;
                else if (merged != null && condition.segments().size() > 1 && merged.documents().isDivisible(condition.segments()))
                {
                    // at a position, which depends on the other elements
                    List<SegmentCondition> atPosition = new ArrayList<>();
                    add(condition, patternPaths, merged, work, atPosition);
                    atPosition.forEach(SegmentCondition::ofWholeValue);
                    conditions.addAll(atPosition);
                }
                else
                    add(condition, patternPaths, merged, work, conditions);
                break;
            case TEXT:
                // Both the matcher and the lists use full analyzed words, even for prefixes. Both omit words over the byte limit.
                Filter.TextMatch match = (Filter.TextMatch) filter;
                SegmentCondition words = words(match.query(), merged, work);
                conditions.add(match.isNegated() ? SegmentCondition.not(words) : words);
                break;
            case PHRASE:
                Filter.PhraseMatch phrase = (Filter.PhraseMatch) filter;
                TextQuery exact = phrase.phrase().exact();
                if (exact != null)
                {
                    SegmentCondition ofPhrase = words(exact, merged, work);
                    conditions.add(phrase.isNegated() ? SegmentCondition.not(ofPhrase) : ofPhrase);
                    break;
                }
                // the index knows only which documents have all words
                isComplete = false;
                if (!phrase.isNegated())
                    conditions.add(words(phrase.phrase().words(), merged, work));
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

    private static SegmentCondition words(TextQuery query, @Nullable JsonIndex merged, SearchLimit work)
    {
        SegmentCondition words = SegmentCondition.text(query, work);
        return merged != null && merged.isDivisible(query) ? words.ofWholeValue() : words;
    }

    /**
     * @return {@code null} if the view has none
     */
    @Nullable
    DividedRows divided()
    {
        return divided;
    }

    /**
     * Lets the rows be found whose parts are in several sources of the view.
     *
     * @param place the path of a sort that has the place of a row from one of its parts, or {@code null}. A part whose value there doesn't match hasn't the place of a row that
     * does, so a condition on it holds for each part
     * @param missing the paths without a value in all documents that match
     */
    void addDividedRows(DividedRows divided, @Nullable String place, List<String> missing) throws IOException
    {
        if (divided.isEmpty())
            return;
        this.divided = divided;
        isComplete = false;
        if (conditions.isEmpty())
            return;
        SegmentCondition candidates = divided.asCondition();
        conditions.replaceAll(condition -> place != null && condition.isAt(place) ? condition : SegmentCondition.union(List.of(condition, candidates)));
        for (String path : missing)
            conditions.add(divided.withoutValue(path));
    }

    private void addUnion(List<Filter> filters, Set<String> patternPaths, @Nullable JsonIndex merged, SearchLimit work, List<SegmentCondition> conditions)
    {
        List<SegmentCondition> members = new ArrayList<>(filters.size());
        for (Filter filter : filters)
        {
            FilterConditions ofMember = new FilterConditions(filter, patternPaths, merged, work, cut);
            isComplete &= ofMember.isComplete;
            if (ofMember.conditions.isEmpty())
                return;
            members.add(SegmentCondition.intersection(ofMember.conditions, work));
        }
        conditions.add(SegmentCondition.union(members));
    }

    private void add(Filter.Condition condition, Set<String> patternPaths, @Nullable JsonIndex merged, SearchLimit work, List<SegmentCondition> conditions)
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
