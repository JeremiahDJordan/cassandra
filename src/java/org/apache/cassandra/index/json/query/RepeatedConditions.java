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
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.text.TextQuery;

/**
 * Leaves out the conditions on words that the order by a score, or another condition beside them, demands already, so that an index looks for the words only once.
 */
final class RepeatedConditions
{
    private RepeatedConditions()
    {
    }

    /**
     * @param search by whose score the rows are ordered, or {@code null}
     * @return a filter that keeps the same documents among those that the search finds
     */
    static Filter leaveOut(Filter filter, @Nullable TextQuery search)
    {
        List<Filter> left = new ArrayList<>();
        addConditions(filter, left);
        int all = left.size();
        for (int i = all - 1; i >= 0; i--)
        {
            boolean isDemanded = search != null && demands(search, left.get(i));
            // one that was left out before doesn't count, so that one of two equal ones stays
            for (int j = 0; j < left.size() && !isDemanded; j++)
                isDemanded = j != i && words(left.get(j)) != null && demands(words(left.get(j)), left.get(i));
            if (isDemanded)
                left.remove(i);
        }
        if (left.size() == all)
            return filter;
        return left.isEmpty() ? Filter.EVERY_DOCUMENT : left.size() == 1 ? left.get(0) : new Filter.Group(Filter.Kind.AND, left);
    }

    /**
     * @param all gets the conditions that a document has to satisfy
     */
    private static void addConditions(Filter filter, List<Filter> all)
    {
        if (filter.kind() != Filter.Kind.AND)
        {
            all.add(filter);
            return;
        }
        for (Filter member : ((Filter.Group) filter).members())
            addConditions(member, all);
    }

    @Nullable
    private static TextQuery words(Filter filter)
    {
        return filter.kind() == Filter.Kind.TEXT && !((Filter.TextMatch) filter).isNegated() ? ((Filter.TextMatch) filter).query() : null;
    }

    /**
     * @return whether it is certain that each document which the search finds satisfies the filter
     */
    private static boolean demands(TextQuery search, Filter filter)
    {
        if (!search.isOfWordsAlone())
            return false;
        TextQuery wanted = words(filter);
        if (wanted == null || !wanted.isOfWordsAlone() || !wanted.isAll())
            return demands(search, filter, 0, 0);
        for (int first = 0, next; first < wanted.words().size(); first = next)
        {
            next = endOfAlternatives(wanted, first);
            if (!demands(search, filter, first, next))
                return false;
        }
        return true;
    }

    /**
     * @param wanted the first of the words that stand for each other if the filter needs all of its words, which is then only about these, and the one after them
     */
    private static boolean demands(TextQuery search, Filter filter, int wanted, int endOfWanted)
    {
        for (int first = 0, next; first < search.words().size(); first = next)
        {
            next = endOfAlternatives(search, first);
            boolean isEnough = isEnough(search, first, next, filter, wanted, endOfWanted);
            // a document has all of the words, or it can have any one
            if (isEnough == search.isAll())
                return isEnough;
        }
        return !search.isAll();
    }

    private static int endOfAlternatives(TextQuery query, int first)
    {
        int next = first + 1;
        while (next < query.words().size() && query.words().get(next).isAlternative())
            next++;
        return next;
    }

    /**
     * @return whether any of some words of the search, at any of its paths, is enough for the filter
     */
    private static boolean isEnough(TextQuery search, int first, int end, Filter filter, int wanted, int endOfWanted)
    {
        for (int i = first; i < end; i++)
        {
            for (int path = 0; path < search.pathCount(); path++)
            {
                if (search.words().get(i).isAt(path) && !isEnough(search.words().get(i), search.path(path), filter, wanted, endOfWanted))
                    return false;
            }
        }
        return true;
    }

    private static boolean isEnough(TextQuery.Word word, int path, Filter filter, int wanted, int endOfWanted)
    {
        if (filter.kind() == Filter.Kind.OR)
        {
            for (Filter member : ((Filter.Group) filter).members())
            {
                if (isEnough(word, path, member, 0, 0))
                    return true;
            }
            return false;
        }
        TextQuery query = words(filter);
        if (query == null || !query.isOfWordsAlone())
            return false;
        int end = endOfWanted == 0 ? query.words().size() : endOfWanted;
        if (endOfWanted == 0 && (query.isAll() ? endOfAlternatives(query, 0) < end : query.minWords() > 1))
            return false;
        for (int i = wanted; i < end; i++)
        {
            for (int j = 0; j < query.pathCount(); j++)
            {
                if (query.words().get(i).isAt(j) && query.path(j) == path && areSame(word, query.words().get(i)))
                    return true;
            }
        }
        return false;
    }

    private static boolean areSame(TextQuery.Word word, TextQuery.Word other)
    {
        if (word.pattern() != null || other.pattern() != null)
            return word.pattern() != null && word.pattern().equals(other.pattern());
        if (word.terms().size() != other.terms().size())
            return false;
        for (int i = 0; i < word.terms().size(); i++)
        {
            if (!Arrays.equals(word.terms().get(i), other.terms().get(i)))
                return false;
        }
        return true;
    }
}
