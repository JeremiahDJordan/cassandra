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
import java.util.BitSet;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.Operator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentKeys;
import org.apache.cassandra.service.reads.sorted.RowKey;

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
    /** Without the divided rows. */
    private List<SegmentCondition> ofParts = List.of();
    @Nullable
    private String place;
    private List<String> missing = List.of();
    final List<SegmentCondition> conditions = new ArrayList<>();
    /** So many keys can be looked up in the time of a read. */
    static final int KEYS_FOR_A_READ = SearchSteps.ROW_READ / SearchSteps.LOOKUP_IN_ORDER;
    /** How many keys a sorted or ranked search has looked up of rows that don't match. One that was read counts as several. */
    long keysInVain;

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
     * @param cut gets the conditions that find the rows about which only the documents tell, as with strings that are longer than their keys, {@code null} if the caller doesn't need them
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

    /**
     * To be called once by each search.
     */
    void use()
    {
        for (SegmentCondition condition : conditions)
            condition.use();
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
     * @return as {@link SegmentCondition#canBeCounted}
     */
    boolean canBeCounted()
    {
        boolean canBeCounted = isComplete;
        for (SegmentCondition condition : conditions)
            canBeCounted &= condition.canBeCounted();
        return canBeCounted;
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

    private FilterConditions()
    {
        this.cut = null;
    }

    /**
     * @param path of the keys
     * @param condition no negation
     * @return the conditions, all of which a row has to match, for one of a filter at another path. Other rows than the right ones can match those that aren't exact
     */
    static List<SegmentCondition> at(String path, Filter.Condition condition, Set<String> patternPaths, SearchLimit work)
    {
        List<SegmentCondition> conditions = new ArrayList<>();
        new FilterConditions().add(condition, condition.operator(), path, patternPaths, null, work, null, conditions);
        return conditions;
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
            case ELEMENTS:
                Filter.ElementMatch elements = (Filter.ElementMatch) filter;
                SegmentCondition candidates = new ElementCandidates(patternPaths, work).of(elements);
                if (merged != null && elements.segments().size() > 1 && merged.documents().isDivisible(elements.segments()))
                    candidates.ofWholeValue();
                if (!elements.isNegated())
                    conditions.add(candidates);
                else if (candidates.isExact())
                    conditions.add(SegmentCondition.not(candidates));
                else
                    isComplete = false;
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
        this.ofParts = new ArrayList<>(conditions);
        this.place = place;
        this.missing = missing;
        addCandidates();
    }

    /**
     * @return whether {@link #lookUpLeftOut} can save reads
     */
    boolean isAnyLeftOut()
    {
        return divided != null && divided.isAnyLeftOut(place);
    }

    /**
     * Changes {@link #conditions} so that they rule out the divided rows that don't match, see {@link DividedRows#lookUpLeftOut}.
     *
     * @return whether they have changed
     */
    boolean lookUpLeftOut() throws IOException
    {
        if (!divided.lookUpLeftOut(ofParts))
            return false;
        conditions.clear();
        conditions.addAll(ofParts);
        addCandidates();
        return true;
    }

    /**
     * @return the places of the entries whose rows don't match for sure, as far as their parts tell
     */
    BitSet withoutMatch(List<BatchedEntries.Found> entries) throws IOException
    {
        return divided.withoutMatch(ofParts, entries);
    }

    /**
     * @return false if the parts of the row tell that it doesn't match
     */
    boolean canMatch(RowKey key) throws IOException
    {
        return !isAnyLeftOut() || divided.canMatch(ofParts, key);
    }

    private void addCandidates() throws IOException
    {
        SegmentCondition candidates = divided.asCondition();
        SegmentCondition leading = divided.leading();
        conditions.replaceAll(condition -> condition == leading || place != null && condition.isAt(place) ? condition : SegmentCondition.union(List.of(condition, candidates)));
        if (leading != null && !conditions.contains(leading))
            conditions.add(0, leading);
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
        List<KeyPath> paths = KeyPath.of(condition.path(), condition.segments());
        if (paths.size() == 1 && paths.get(0).isExact)
        {
            add(condition, condition.operator(), paths.get(0).path, patternPaths, merged, work, cut, conditions);
            return;
        }
        Operator operator = condition.operator();
        Operator positive = operator.isNegation() ? operator.negation() : operator;
        boolean isExact = true;
        for (KeyPath path : paths)
            isExact &= path.isExact;
        // of a path with more steps of digits than are looked up only the documents tell
        if (paths.isEmpty() || operator == Operator.NOT_ALL || operator.isNegation() && !isExact)
        {
            isComplete = false;
            return;
        }
        if (operator.isNegation())
            addNegation(doubtful -> anyOf(condition, positive, paths, patternPaths, merged, work, doubtful), conditions);
        else
            conditions.add(anyOf(condition, positive, paths, patternPaths, merged, work, cut));
    }

    /**
     * The condition at one of the paths. Of one that isn't exact the rows may not match.
     */
    private SegmentCondition anyOf(Filter.Condition condition, Operator operator, List<KeyPath> paths, Set<String> patternPaths, @Nullable JsonIndex merged, SearchLimit work,
                                   @Nullable List<SegmentCondition> cut)
    {
        List<SegmentCondition> any = new ArrayList<>(paths.size());
        for (KeyPath path : paths)
        {
            List<SegmentCondition> all = new ArrayList<>();
            boolean wasComplete = isComplete;
            add(condition, operator, path.path, patternPaths, merged, work, path.isExact ? cut : null, all);
            if (!path.isExact)
                isComplete = wasComplete;
            SegmentCondition ofPath = all.isEmpty() ? SegmentCondition.isDocument().notExact() : SegmentCondition.intersection(all, work);
            any.add(path.isExact ? ofPath : ofPath.notExact());
        }
        return any.size() == 1 ? any.get(0) : SegmentCondition.union(any);
    }

    private void add(Filter.Condition condition, Operator operator, String path, Set<String> patternPaths, @Nullable JsonIndex merged, SearchLimit work,
                     @Nullable List<SegmentCondition> cut, List<SegmentCondition> conditions)
    {
        List<JsonValue> literals = condition.literals();
        switch (operator)
        {
            case EQ:
            case IN:
                if (literals.size() == 1 && literals.get(0).isContainer())
                    conditions.addAll(SegmentCondition.isContainer(path, literals.get(0)));
                else
                    conditions.add(anyOf(path, literals, work, cut));
                break;
            case NE:
            case NOT_IN:
                addNegation(doubtful -> anyOf(path, literals, work, doubtful), conditions);
                break;
            case NOT_GT:
            case NOT_GTE:
            case NOT_LT:
            case NOT_LTE:
                addNegation(doubtful -> range(path, operator.negation(), literals.get(0), work, doubtful), conditions);
                break;
            case ALL:
                for (JsonValue literal : literals)
                    conditions.add(cut == null || literal.isContainer() ? SegmentCondition.contains(path, literal, work)
                                                                        : SegmentCondition.anyOf(path, List.of(literal), work, cut));
                break;
            case EXISTS:
                conditions.add(SegmentCondition.exists(path));
                break;
            case NOT_EXISTS:
                conditions.add(SegmentCondition.not(SegmentCondition.exists(path)));
                break;
            case NULL:
                conditions.add(SegmentCondition.isNull(path));
                break;
            case NOT_NULL:
                conditions.add(SegmentCondition.not(SegmentCondition.isNull(path)));
                break;
            case HAS_VALUE:
                conditions.add(SegmentCondition.exists(path));
                // which element has the empty value isn't known
                if (SegmentKeys.isOfAny(path))
                {
                    conditions.add(SegmentCondition.isDocument().notExact());
                    break;
                }
                conditions.add(SegmentCondition.not(SegmentCondition.isEmpty(path)));
                leaveContainers(path, cut);
                break;
            case NOT_HAS_VALUE:
                List<SegmentCondition> without = new ArrayList<>(List.of(SegmentCondition.not(SegmentCondition.exists(path)), SegmentCondition.isEmpty(path)));
                if (leaveContainers(path, cut))
                    without.add(SegmentCondition.isContainerWithoutSureValue(path));
                conditions.add(SegmentCondition.union(without));
                break;
            case SIZE:
                conditions.add(hasLength(condition, path, work));
                break;
            case NOT_SIZE:
                conditions.add(SegmentCondition.not(hasLength(condition, path, work)));
                break;
            case ELEM_MATCH:
                conditions.add(element(condition, path, work, cut));
                break;
            case NOT_ELEM_MATCH:
                addNegation(doubtful -> element(condition, path, work, doubtful), conditions);
                break;
            case LIKE:
            case FUZZY:
            case REGEXP:
                conditions.add(SegmentCondition.matching(path, condition.pattern(), patternPaths.contains(EscapedPaths.withoutPositions(path)), work));
                break;
            case GEO_WITHIN:
                conditions.add(SegmentCondition.withinArea(path, condition.area(), work));
                break;
            case NOT_ALL:
            case NOT_LIKE:
            case NOT_FUZZY:
            case NOT_REGEXP:
            case NOT_GEO_WITHIN:
                isComplete = false;
                break;
            default:
                addRange(range(path, operator, literals.get(0), work, cut), conditions);
        }
    }

    /**
     * @param negated makes the condition, and adds one for the rows about which the documents decide to a list
     */
    private void addNegation(Function<List<SegmentCondition>, SegmentCondition> negated, List<SegmentCondition> conditions)
    {
        List<SegmentCondition> doubtful = cut == null ? new ArrayList<>() : cut;
        SegmentCondition condition = negated.apply(doubtful);
        if (!condition.isExact())
        {
            isComplete = false;
            return;
        }
        SegmentCondition negation = SegmentCondition.not(condition);
        if (cut == null && !doubtful.isEmpty())
        {
            isComplete = false;
            doubtful.add(negation);
            negation = SegmentCondition.union(doubtful);
        }
        conditions.add(negation);
    }

    private static SegmentCondition anyOf(String path, List<JsonValue> literals, SearchLimit work, @Nullable List<SegmentCondition> cut)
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

    /**
     * Only the documents tell whether an object or an array at the path has a value in it.
     *
     * @return whether the conditions have to find them
     */
    private boolean leaveContainers(String path, @Nullable List<SegmentCondition> cut)
    {
        if (cut == null)
            isComplete = false;
        else
            cut.add(SegmentCondition.isContainerWithoutSureValue(path));
        return cut == null;
    }

    private static SegmentCondition hasLength(Filter.Condition condition, String path, SearchLimit work)
    {
        if (condition.ranges().isEmpty())
            return SegmentCondition.hasLength(path, length(condition.size(0)));
        int from = 0;
        int to = Integer.MAX_VALUE;
        for (int i = 0; i < condition.ranges().size(); i++)
        {
            Operator operator = condition.ranges().get(i);
            int bound = length(condition.size(i));
            if (operator.isLowerBound())
                from = operator == Operator.GTE ? bound : length(bound + 1L);
            else
                to = operator == Operator.LT ? bound : length(bound + 1L);
        }
        return SegmentCondition.hasLength(path, from, Math.max(from, to), work);
    }

    /**
     * No array is as long as the greatest int.
     */
    private static int length(long size)
    {
        return (int) Math.min(size, Integer.MAX_VALUE);
    }

    private static SegmentCondition element(Filter.Condition condition, String path, SearchLimit work, @Nullable List<SegmentCondition> cut)
    {
        if (condition.ranges().isEmpty())
            return SegmentCondition.hasElement(path, condition.literals(), work, cut);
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
        return SegmentCondition.elementInRange(path, from, includesFrom, to, includesTo, work, cut);
    }

    private static SegmentCondition range(String path, Operator operator, JsonValue bound, SearchLimit work, @Nullable List<SegmentCondition> cut)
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
