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

import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.Operator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;

/**
 * Finds the rows with an array of which one element may satisfy a filter. The keys tell what values the elements of an array have, but not which of them are in the same element. So
 * they decide about one condition, and for several the documents do. A negation in the filter is left to the documents, too, as another element can have the value.
 */
final class ElementCandidates
{
    private static final String ANY_STEP = '.' + EscapedPaths.escape(EscapedPaths.ANY);

    private final Set<String> patternPaths;
    private final SearchLimit work;

    /**
     * @param patternPaths those that have the keys for patterns
     * @param work of the search
     */
    ElementCandidates(Set<String> patternPaths, SearchLimit work)
    {
        this.patternPaths = patternPaths;
        this.work = work;
    }

    /**
     * @return the rows with such an element, also for a filter that no element may satisfy
     */
    SegmentCondition of(Filter.ElementMatch match)
    {
        return of(match, Collections.emptyList());
    }

    /**
     * @param outer the steps from the document to the element that the filter is about, none if it is the document
     */
    private SegmentCondition of(Filter.ElementMatch match, List<String> outer)
    {
        List<String> element = new ArrayList<>(outer);
        element.addAll(match.segments());
        if (match.takesObject())
        {
            // the elements of an array are in a condition of their own
            element.remove(element.size() - 1);
            SegmentCondition ofObject = find(match.filter(), element);
            return ofObject == null ? anyElement(match, element) : ofObject.notExact();
        }
        element.add(EscapedPaths.ANY);
        SegmentCondition candidates = find(match.filter(), element);
        return candidates == null ? anyElement(match, element) : candidates;
    }

    private static SegmentCondition anyElement(Filter.ElementMatch match, List<String> element)
    {
        List<SegmentCondition> any = new ArrayList<>();
        for (KeyPath path : KeyPath.of(EscapedPaths.join(element), element))
        {
            SegmentCondition ofPath = match.asked() == null ? SegmentCondition.exists(path.path) : SegmentCondition.isContainerOfKind(path.path, match.asked());
            any.add(path.isExact && match.filter().kind() == Filter.Kind.EVERY_DOCUMENT ? ofPath : ofPath.notExact());
        }
        return any.isEmpty() ? SegmentCondition.isDocument().notExact() : any.size() == 1 ? any.get(0) : SegmentCondition.union(any);
    }

    /**
     * @return {@code null} if the keys say nothing about the filter
     */
    @Nullable
    private SegmentCondition find(Filter filter, List<String> element)
    {
        switch (filter.kind())
        {
            case AND:
                return all(((Filter.Group) filter).members(), element);
            case OR:
                List<SegmentCondition> any = new ArrayList<>();
                for (Filter member : ((Filter.Group) filter).members())
                {
                    SegmentCondition ofMember = find(member, element);
                    if (ofMember == null)
                        return null;
                    any.add(ofMember);
                }
                return SegmentCondition.union(any);
            case CONDITION:
                return find((Filter.Condition) filter, element);
            case ELEMENTS:
                Filter.ElementMatch inner = (Filter.ElementMatch) filter;
                return inner.isNegated() ? null : of(inner, element);
            case TEXT:
                Filter.TextMatch text = (Filter.TextMatch) filter;
                return text.isNegated() ? null : SegmentCondition.text(text.query(), work).notExact();
            case PHRASE:
                Filter.PhraseMatch phrase = (Filter.PhraseMatch) filter;
                return phrase.isNegated() ? null : SegmentCondition.text(phrase.phrase().exact() != null ? phrase.phrase().exact() : phrase.phrase().words(), work).notExact();
            default:
                return null;
        }
    }

    @Nullable
    private SegmentCondition all(List<Filter> members, List<String> element)
    {
        List<Filter> left = new ArrayList<>(members);
        List<SegmentCondition> all = new ArrayList<>();
        int conditions = 0;
        while (!left.isEmpty())
        {
            Filter member = left.remove(0);
            Filter.Condition other = otherBound(member, left);
            if (other != null)
                left.remove(other);
            SegmentCondition found = other == null ? find(member, element) : range((Filter.Condition) member, other, element);
            if (found != null)
                all.add(found);
            conditions++;
        }
        if (all.isEmpty())
            return null;
        SegmentCondition intersection = SegmentCondition.intersection(all, work);
        return conditions == 1 ? intersection : intersection.notExact();
    }

    /**
     * @return a condition that is the other side of a range for the same value, or {@code null}
     */
    @Nullable
    private static Filter.Condition otherBound(Filter filter, List<Filter> others)
    {
        if (!isRange(filter))
            return null;
        Filter.Condition bound = (Filter.Condition) filter;
        for (Filter candidate : others)
        {
            if (!isRange(candidate))
                continue;
            Filter.Condition other = (Filter.Condition) candidate;
            if (other.path().equals(bound.path()) && other.operator().isLowerBound() != bound.operator().isLowerBound() && other.literals().get(0).kind() == bound.literals().get(0).kind())
                return other;
        }
        return null;
    }

    private static boolean isRange(Filter filter)
    {
        return filter.kind() == Filter.Kind.CONDITION && ((Filter.Condition) filter).operator().isRange();
    }

    private SegmentCondition range(Filter.Condition bound, Filter.Condition other, List<String> element)
    {
        Filter.Condition lower = bound.operator().isLowerBound() ? bound : other;
        Filter.Condition upper = lower == bound ? other : bound;
        JsonValue from = lower.literals().get(0);
        JsonValue to = upper.literals().get(0);
        return atPaths(bound, element, path -> SegmentCondition.range(path, from, lower.operator() == Operator.GTE, to, upper.operator() == Operator.LTE, work));
    }

    private interface AtPath
    {
        SegmentCondition of(String path);
    }

    /**
     * @return {@code null} if the documents decide, as there are too many paths
     */
    @Nullable
    private static SegmentCondition atPaths(Filter.Condition condition, List<String> element, AtPath conditions)
    {
        List<String> segments = new ArrayList<>(element);
        segments.addAll(condition.segments());
        List<SegmentCondition> any = new ArrayList<>();
        for (KeyPath path : KeyPath.of(EscapedPaths.join(segments), segments))
        {
            SegmentCondition ofPath = conditions.of(path.path);
            any.add(path.isExact ? ofPath : ofPath.notExact());
        }
        return any.isEmpty() ? null : any.size() == 1 ? any.get(0) : SegmentCondition.union(any);
    }

    @Nullable
    private SegmentCondition find(Filter.Condition condition, List<String> element)
    {
        Operator operator = condition.operator();
        boolean isOfElement = condition.segments().isEmpty();
        // each element is there
        if (operator.isNegation() || isOfElement && operator == Operator.EXISTS)
            return null;
        // an element that is an array isn't looked into
        if (isOfElement && (operator == Operator.EQ || operator == Operator.IN))
            return atPaths(condition, element, path -> SegmentCondition.hasElement(path.substring(0, path.length() - ANY_STEP.length()), condition.literals(), work, null));
        return atPaths(condition, element, path -> {
            List<SegmentCondition> all = FilterConditions.at(path, condition, patternPaths, work);
            SegmentCondition intersection = SegmentCondition.intersection(all, work);
            // the parts of one condition can be true for different elements, and a pattern also finds the strings in an element that is an array
            return all.size() == 1 && !(isOfElement && operator.isPattern()) ? intersection : intersection.notExact();
        });
    }
}
