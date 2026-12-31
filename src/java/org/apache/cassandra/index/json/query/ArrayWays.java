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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;

/**
 * Writes a filter whose paths go through objects or arrays, with {@link EscapedPaths#EACH}, as one whose paths go through objects, and through arrays only where the searched documents
 * have some. The index has different keys for the two. Documents are matched with the filter as it was.
 */
public final class ArrayWays
{
    /** What the searched documents have at a path. */
    public interface Kinds
    {
        /**
         * @param segments with {@link EscapedPaths#ANY} for the elements of arrays on the way
         */
        boolean hasArray(List<String> segments);

        /**
         * @return whether there can be something other than an array
         */
        default boolean hasObject(List<String> segments)
        {
            return true;
        }
    }

    /** Of one path, twice as many for each step that has both. */
    private static final int MAX_WAYS = 8;

    private final Kinds kinds;

    private ArrayWays(Kinds kinds)
    {
        this.kinds = kinds;
    }

    /**
     * @return whether a path in the filter goes through objects or arrays, so that {@link #of} changes it
     */
    public static boolean areIn(Filter filter)
    {
        switch (filter.kind())
        {
            case AND:
            case OR:
                for (Filter member : ((Filter.Group) filter).members())
                {
                    if (areIn(member))
                        return true;
                }
                return false;
            case CONDITION:
                return ((Filter.Condition) filter).segments().contains(EscapedPaths.EACH);
            case ELEMENTS:
                return ((Filter.ElementMatch) filter).segments().contains(EscapedPaths.EACH) || areIn(((Filter.ElementMatch) filter).filter());
            default:
                return false;
        }
    }

    /**
     * @return the filter, in which the paths with too many ways keep their {@link EscapedPaths#EACH}. The documents decide about those
     */
    public static Filter of(Filter filter, Kinds kinds)
    {
        return areIn(filter) ? new ArrayWays(kinds).of(filter, Collections.emptyList(), MAX_WAYS) : filter;
    }

    /**
     * @param outer the steps from the document to the element that the filter is about, none if it is the document
     * @param most how many ways each path can have
     */
    private Filter of(Filter filter, List<String> outer, int most)
    {
        switch (filter.kind())
        {
            case AND:
            case OR:
                List<Filter> members = new ArrayList<>();
                for (Filter member : ((Filter.Group) filter).members())
                    members.add(of(member, outer, most));
                return group(filter.kind(), members);
            case CONDITION:
                Filter.Condition condition = (Filter.Condition) filter;
                boolean isNegation = condition.operator().isNegation();
                Operator operator = isNegation ? condition.operator().negation() : condition.operator();
                Filter ways = ways(condition.segments(), outer, most, (segments, from, left) -> condition.at(segments, operator));
                return isNegation ? negation(ways) : ways;
            case ELEMENTS:
                Filter.ElementMatch match = (Filter.ElementMatch) filter;
                Filter waysOfElements = ways(match.segments(), outer, most, (segments, from, left) -> elements(match, segments, from, left));
                return match.isNegated() ? negation(waysOfElements) : waysOfElements;
            default:
                return filter;
        }
    }

    private interface AtPath
    {
        /**
         * @param segments in which only the last one is {@link EscapedPaths#EACH}, unless there are too many ways
         * @param outer the steps before them
         * @param most how many ways the paths behind them can have
         */
        Filter of(List<String> segments, List<String> outer, int most);
    }

    /**
     * @return a filter for the documents in which one of the ways leads to a match
     */
    private Filter ways(List<String> segments, List<String> outer, int most, AtPath atPath)
    {
        int each = segments.indexOf(EscapedPaths.EACH);
        if (each < 0 || each == segments.size() - 1)
            return atPath.of(segments, outer, most);
        List<String> array = segments.subList(0, each);
        List<String> rest = segments.subList(each + 1, segments.size());
        List<String> fromDocument = joined(outer, array);
        boolean hasArray = kinds.hasArray(fromDocument);
        boolean hasObject = !hasArray || kinds.hasObject(fromDocument);
        if (hasArray && hasObject)
        {
            most /= 2;
            if (most == 0)
                return atPath.of(segments, outer, most);
        }
        List<Filter> ways = new ArrayList<>(2);
        if (hasObject)
            ways.add(ways(joined(array, rest), outer, most, atPath));
        if (hasArray)
            ways.add(inArray(array, ways(rest, joined(fromDocument, List.of(EscapedPaths.ANY)), most, atPath)));
        return group(Filter.Kind.OR, ways);
    }

    private static Filter inArray(List<String> array, Filter ofElement)
    {
        return new Filter.ElementMatch(EscapedPaths.join(array), array, JsonValue.Kind.OBJECT, ofElement, false);
    }

    /**
     * One element of the array at a path, or the object there if the path takes one, satisfies the filter of a match.
     */
    private Filter elements(Filter.ElementMatch match, List<String> segments, List<String> outer, int most)
    {
        boolean takesObject = match.takesObject();
        List<String> array = takesObject ? segments.subList(0, segments.size() - 1) : segments;
        if (array.contains(EscapedPaths.EACH))
            return new Filter.ElementMatch(EscapedPaths.join(segments), segments, match.asked(), match.filter(), false);
        List<String> fromDocument = joined(outer, array);
        List<String> element = joined(fromDocument, List.of(EscapedPaths.ANY));
        if (!takesObject)
            return new Filter.ElementMatch(EscapedPaths.join(array), array, match.asked(), of(match.filter(), element, most), false);
        boolean hasArray = kinds.hasArray(fromDocument);
        boolean hasObject = !hasArray || kinds.hasObject(fromDocument);
        if (hasArray && hasObject)
        {
            most /= 2;
            if (most == 0)
            {
                // with the step once more, as one at the end alone would be only about the object
                List<String> undecided = joined(segments, List.of(EscapedPaths.EACH));
                return new Filter.ElementMatch(EscapedPaths.join(undecided), undecided, match.asked(), match.filter(), false);
            }
        }
        List<Filter> ways = new ArrayList<>(2);
        if (hasObject)
        {
            // without a value of the object that has to be there, a document without the object would match as well
            if (needsMember(match.filter()))
                ways.add(of(below(array, match.filter()), outer, most));
            else
                ways.add(new Filter.ElementMatch(EscapedPaths.join(segments), segments, match.asked(), of(match.filter(), fromDocument, most), false));
        }
        if (hasArray)
            ways.add(inArray(array, of(match.filter(), element, most)));
        return group(Filter.Kind.OR, ways);
    }

    /**
     * @return whether only an object with one of the members in the filter can satisfy it. Words are also found in arrays
     */
    private static boolean needsMember(Filter filter)
    {
        switch (filter.kind())
        {
            case AND:
                for (Filter member : ((Filter.Group) filter).members())
                {
                    if (needsMember(member))
                        return true;
                }
                return false;
            case OR:
                for (Filter member : ((Filter.Group) filter).members())
                {
                    if (!needsMember(member))
                        return false;
                }
                return true;
            case CONDITION:
                return !((Filter.Condition) filter).operator().isNegation() && !((Filter.Condition) filter).segments().isEmpty();
            case ELEMENTS:
                return !((Filter.ElementMatch) filter).isNegated();
            default:
                return false;
        }
    }

    /**
     * @return the filter for an object as one for what the object is in
     */
    private static Filter below(List<String> object, Filter filter)
    {
        switch (filter.kind())
        {
            case AND:
            case OR:
                List<Filter> members = new ArrayList<>();
                for (Filter member : ((Filter.Group) filter).members())
                    members.add(below(object, member));
                return new Filter.Group(filter.kind(), members);
            case CONDITION:
                return ((Filter.Condition) filter).at(below(object, ((Filter.Condition) filter).segments()), ((Filter.Condition) filter).operator());
            case ELEMENTS:
                Filter.ElementMatch match = (Filter.ElementMatch) filter;
                List<String> segments = below(object, match.segments());
                return new Filter.ElementMatch(EscapedPaths.join(segments), segments, match.asked(), match.filter(), match.isNegated());
            // their paths begin at the document
            case TEXT:
            case PHRASE:
                return filter;
            default:
                throw new IllegalArgumentException("Not a filter for an object: " + filter.kind());
        }
    }

    private static List<String> below(List<String> object, List<String> segments)
    {
        List<String> all = joined(object, segments);
        // digits are a member of an object
        String first = EscapedPaths.memberName(segments.get(0));
        if (first != null)
            all.set(object.size(), EscapedPaths.member(first));
        return all;
    }

    private static Filter negation(Filter filter)
    {
        switch (filter.kind())
        {
            case EVERY_DOCUMENT:
                return Filter.NOTHING;
            case NOTHING:
                return Filter.EVERY_DOCUMENT;
            case AND:
            case OR:
                List<Filter> members = new ArrayList<>();
                for (Filter member : ((Filter.Group) filter).members())
                    members.add(negation(member));
                return new Filter.Group(filter.kind() == Filter.Kind.AND ? Filter.Kind.OR : Filter.Kind.AND, members);
            case CONDITION:
                Filter.Condition condition = (Filter.Condition) filter;
                return condition.at(condition.segments(), condition.operator().negation());
            case ELEMENTS:
                Filter.ElementMatch match = (Filter.ElementMatch) filter;
                return new Filter.ElementMatch(match.path(), match.segments(), match.asked(), match.filter(), !match.isNegated());
            case TEXT:
                Filter.TextMatch text = (Filter.TextMatch) filter;
                return new Filter.TextMatch(text.paths(), text.query(), !text.isNegated());
            case PHRASE:
                Filter.PhraseMatch phrase = (Filter.PhraseMatch) filter;
                return new Filter.PhraseMatch(phrase.path(), phrase.phrase(), !phrase.isNegated());
            default:
                throw new IllegalArgumentException("No negation of " + filter.kind());
        }
    }

    /**
     * @return the only member, or all in a group. No member of an {@code OR} matches nothing
     */
    private static Filter group(Filter.Kind kind, List<Filter> members)
    {
        return members.isEmpty() ? Filter.NOTHING : members.size() == 1 ? members.get(0) : new Filter.Group(kind, members);
    }

    private static List<String> joined(List<String> first, List<String> rest)
    {
        List<String> all = new ArrayList<>(first.size() + rest.size());
        all.addAll(first);
        all.addAll(rest);
        return all;
    }
}
