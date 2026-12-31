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

package org.apache.cassandra.index.json.matcher;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.IntConsumer;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.PathLookup;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.text.TextPaths;

/**
 * Whether one element of an array satisfies a filter, prepared to test many documents.
 */
final class ElementCondition
{
    private final PathLookup path;
    /** The names on the way from the document to an element, with {@link EscapedPaths#ANY} for each array. A document has no words of an array directly in another one. */
    private final List<String> way;
    private final TextPaths textPaths;
    /** Whether an object in the place of the array is like its only element. */
    private final boolean takesObject;
    @Nullable
    private final JsonValue.Kind asked;
    private final Test filter;
    private final boolean isNegated;

    private interface Test
    {
        boolean matches(Element element);
    }

    /**
     * An element with its words, which are looked for as in a document that has nothing else.
     */
    private final class Element
    {
        private final JsonValue value;
        private final IntConsumer onWords;
        @Nullable
        private MatchedDocument alone;

        private Element(JsonValue value, IntConsumer onWords)
        {
            this.value = value;
            this.onWords = onWords;
        }

        private MatchedDocument alone()
        {
            if (alone == null)
            {
                JsonValue document = value;
                for (int i = way.size() - 1; i >= 0; i--)
                    document = way.get(i).equals(EscapedPaths.ANY) ? ArrayValue.of(List.of(document)) : ObjectValue.of(Collections.singletonMap(way.get(i), document));
                alone = new MatchedDocument((ObjectValue) document, textPaths);
            }
            return alone;
        }

        private void countWords()
        {
            if (alone != null)
                onWords.accept(alone.analyzedWords() + alone.wordsOfPhrases());
        }
    }

    ElementCondition(Filter.ElementMatch match, TextPaths textPaths)
    {
        this(match, textPaths, Collections.emptyList());
    }

    private ElementCondition(Filter.ElementMatch match, TextPaths textPaths, List<String> outer)
    {
        this.textPaths = textPaths;
        takesObject = match.takesObject();
        List<String> array = takesObject ? match.segments().subList(0, match.segments().size() - 1) : match.segments();
        path = new PathLookup(array);
        way = new ArrayList<>(outer);
        for (String segment : array)
        {
            String name = EscapedPaths.memberName(segment);
            way.add(name == null ? EscapedPaths.ANY : name);
        }
        way.add(EscapedPaths.ANY);
        asked = match.asked();
        filter = test(match.filter());
        isNegated = match.isNegated();
    }

    /**
     * @return whether a filter for elements has a condition on words
     */
    static boolean readsWords(Filter filter)
    {
        switch (filter.kind())
        {
            case AND:
            case OR:
                for (Filter member : ((Filter.Group) filter).members())
                {
                    if (readsWords(member))
                        return true;
                }
                return false;
            case ELEMENTS:
                return readsWords(((Filter.ElementMatch) filter).filter());
            default:
                return filter.kind() == Filter.Kind.TEXT || filter.kind() == Filter.Kind.PHRASE;
        }
    }

    /**
     * @param document or an element of an array that the condition is in
     * @param onWords gets the number of words that an element was cut into
     */
    boolean matches(JsonValue document, IntConsumer onWords)
    {
        return (path.hasSeveral() ? path.anyMatch(document, value -> hasElement(value, onWords)) : hasElement(path.find(document), onWords)) != isNegated;
    }

    private boolean hasElement(@Nullable JsonValue value, IntConsumer onWords)
    {
        if (takesObject && value != null && value.kind() == JsonValue.Kind.OBJECT)
            return isMatch(value, onWords);
        if (value == null || value.kind() != JsonValue.Kind.ARRAY)
            return false;
        ArrayValue array = (ArrayValue) value;
        for (int i = 0; i < array.size(); i++)
        {
            JsonValue element = array.element(i);
            if ((asked == null || element.kind() == asked) && isMatch(element, onWords))
                return true;
        }
        return false;
    }

    private boolean isMatch(JsonValue value, IntConsumer onWords)
    {
        Element element = new Element(value, onWords);
        boolean matches = filter.matches(element);
        element.countWords();
        return matches;
    }

    private Test test(Filter filter)
    {
        switch (filter.kind())
        {
            case EVERY_DOCUMENT:
                return element -> true;
            case AND:
            case OR:
                List<Filter> members = ((Filter.Group) filter).members();
                Test[] tests = new Test[members.size()];
                int size = 0;
                // words take longer than anything else
                for (Filter member : members)
                {
                    if (!readsWords(member))
                        tests[size++] = test(member);
                }
                for (Filter member : members)
                {
                    if (readsWords(member))
                        tests[size++] = test(member);
                }
                boolean isAnd = filter.kind() == Filter.Kind.AND;
                return element -> matches(tests, isAnd, element);
            case CONDITION:
                PathCondition condition = new PathCondition((Filter.Condition) filter);
                return element -> condition.matches(element.value);
            case ELEMENTS:
                ElementCondition inner = new ElementCondition((Filter.ElementMatch) filter, textPaths, way);
                return element -> inner.matches(element.value, element.onWords);
            case TEXT:
                Filter.TextMatch text = (Filter.TextMatch) filter;
                return element -> text.query().matches(element.alone().text()) != text.isNegated();
            case PHRASE:
                Filter.PhraseMatch phrase = (Filter.PhraseMatch) filter;
                return element -> element.alone().hasPhrase(phrase.phrase()) != phrase.isNegated();
            default:
                throw new IllegalArgumentException("Not a filter for an element: " + filter.kind());
        }
    }

    private static boolean matches(Test[] tests, boolean isAnd, Element element)
    {
        for (Test test : tests)
        {
            if (test.matches(element) != isAnd)
                return !isAnd;
        }
        return isAnd;
    }
}
