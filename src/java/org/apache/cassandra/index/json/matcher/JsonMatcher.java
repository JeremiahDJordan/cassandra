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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.function.IntConsumer;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.Numbers;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.IdValue;
import org.apache.cassandra.index.json.query.Operator;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextQuery;

/**
 * Tells whether a row, as it is stored, satisfies the filter of a query. It defines the result of a query: the index
 * only gives the rows to test.
 * <p>
 * Of the limits of the index only the length of a number has an effect: a stored document over the others is matched as
 * a whole. A row whose document is null or not a valid one matches no filter, whatever the filter says of its key. The
 * text is parsed into a tree only when a condition reads a value of the document.
 * <p>
 * Immutable, and safe to share between threads.
 */
public final class JsonMatcher
{
    private final Test filter;
    private final DocumentParser.Paths paths = new DocumentParser.Paths();
    private final int maxNumberLength;
    private final TextPaths textPaths;
    private boolean readsWords;

    /**
     * @param idConditions those of the expression to match, which hold it and the type of the partition key; the
     * numbers of the documents have the length limit of the expression
     * @param textPaths with which the expression was parsed
     */
    public JsonMatcher(IdConditions idConditions, TextPaths textPaths)
    {
        this.textPaths = textPaths;
        this.filter = test(idConditions.expression().filter(), idConditions, idConditions.type());
        this.maxNumberLength = idConditions.expression().maxNumberLength();
        SortOrder sort = idConditions.expression().sort();
        if (sort != null)
        {
            for (SortOrder.Field field : sort.fields())
                if (field.keyColumn == null)
                    paths.add(EscapedPaths.split(field.path));
        }
        if (sort != null && sort.search() != null)
            addPaths(sort.search());
    }

    private void addPath(List<String> segments)
    {
        List<String> names = new ArrayList<>(segments);
        names.removeIf(segment -> segment.equals(EscapedPaths.EACH));
        boolean hasPosition = false;
        for (String name : names)
            hasPosition |= EscapedPaths.arrayPosition(name) >= 0;
        if (names.size() < segments.size() && !hasPosition)
            paths.addThroughArrays(names);
        else
            paths.add(segments);
    }

    private void addPaths(TextQuery query)
    {
        readsWords = true;
        for (int i = 0; i < query.pathCount(); i++)
        {
            for (List<String> place : textPaths.places(query.path(i)))
                paths.addThroughArrays(place);
        }
    }

    /**
     * @return the members of a document that the filter and the order read
     */
    public Set<String> members()
    {
        return paths.members();
    }

    /**
     * @return whether documents are cut into words, which takes much longer than any other test
     */
    public boolean readsWords()
    {
        return readsWords;
    }

    /** Keeps the values for the filter and the order, or returns {@code null} for an invalid document. */
    @Nullable
    public MatchedDocument parse(ByteBuffer text)
    {
        try
        {
            return new MatchedDocument(DocumentParser.parsePaths(text, maxNumberLength, paths), textPaths);
        }
        catch (InvalidJsonException e)
        {
            // such a row can only have been written without the validation of the index
            return null;
        }
    }

    /**
     * The text is read once at most, and not at all when the key alone excludes the row.
     *
     * @param key the serialized partition key; its position is not changed
     * @param document the stored text, or {@code null} when the row has none; its position is not changed
     */
    public boolean matches(ByteBuffer key, @Nullable ByteBuffer document)
    {
        return matches(key, document, words -> {});
    }

    /**
     * @param onWords gets the number of words that the document was cut into, if there are any
     */
    public boolean matches(ByteBuffer key, @Nullable ByteBuffer document, IntConsumer onWords)
    {
        if (document == null)
            return false;
        return matches(new Row(key, document, null, this), onWords);
    }

    /**
     * As {@link #matches(ByteBuffer, ByteBuffer, IntConsumer)}, for a document that has no text.
     *
     * @param document has at least the {@link #members}
     */
    public boolean matches(ByteBuffer key, ObjectValue document, IntConsumer onWords)
    {
        return matches(new Row(key, null, document(document), this), onWords);
    }

    public MatchedDocument document(ObjectValue root)
    {
        return new MatchedDocument(root, textPaths);
    }

    private boolean matches(Row row, IntConsumer onWords)
    {
        // a filter that did not look at the document says nothing of its validity
        boolean matches = filter.matches(row) && row.isValid();
        int words = row.document == null ? 0 : row.document.analyzedWords() + row.document.wordsOfPhrases();
        if (words > 0)
            onWords.accept(words);
        return matches;
    }

    /**
     * As {@link #matches(ByteBuffer, ByteBuffer)}, for a document that is parsed already.
     */
    public boolean matchesParsed(ByteBuffer key, MatchedDocument document)
    {
        return filter.matches(new Row(key, null, document, this));
    }

    /**
     * @param key the serialized partition key; its position is not changed
     * @return false when the key alone excludes the row
     */
    public boolean mayMatch(ByteBuffer key)
    {
        return mayMatch(filter, new Row(key, null, null, this));
    }

    private static boolean mayMatch(Test test, Row row)
    {
        if (test.cost == Cost.KEY)
            return test.matches(row);
        if (!(test instanceof GroupTest) || !((GroupTest) test).isAnd)
            return true;
        for (Test member : ((GroupTest) test).members)
        {
            if (!mayMatch(member, row))
                return false;
        }
        return true;
    }

    private Test test(Filter filter, IdConditions idConditions, @Nullable IdType idType)
    {
        switch (filter.kind())
        {
            case EVERY_DOCUMENT:
                return new Test(Cost.KEY)
                {
                    @Override
                    boolean matches(Row row)
                    {
                        return true;
                    }
                };
            case NOTHING:
                return new Test(Cost.KEY)
                {
                    @Override
                    boolean matches(Row row)
                    {
                        return false;
                    }
                };
            case AND:
            case OR:
            {
                List<Filter> members = ((Filter.Group) filter).members();
                Test[] tests = new Test[members.size()];
                for (int i = 0; i < tests.length; i++)
                    tests[i] = test(members.get(i), idConditions, idType);
                Arrays.sort(tests, Comparator.comparing(test -> test.cost));
                return new GroupTest(filter.kind() == Filter.Kind.AND, tests);
            }
            case CONDITION:
            {
                Filter.Condition condition = (Filter.Condition) filter;
                if (!condition.path().equals("_id"))
                {
                    addPath(condition.segments());
                    return new PathTest(condition);
                }
                if (condition.operator().isRange() || condition.operator().isNegatedRange())
                    return new KeyRangeTest(condition.operator(), idConditions.bound(condition), idType);
                return new KeyTest(condition.operator(), idConditions.keys(condition));
            }
            case ELEMENTS:
            {
                Filter.ElementMatch match = (Filter.ElementMatch) filter;
                addPath(match.segments());
                readsWords |= ElementCondition.readsWords(match.filter());
                return new ElementTest(match, textPaths);
            }
            case TEXT:
            {
                Filter.TextMatch match = (Filter.TextMatch) filter;
                addPaths(match.query());
                return new TextTest(match);
            }
            case PHRASE:
            {
                Filter.PhraseMatch match = (Filter.PhraseMatch) filter;
                for (List<String> place : textPaths.places(match.phrase()))
                    paths.addThroughArrays(place);
                readsWords = true;
                return new PhraseTest(match);
            }
            default:
                throw new IllegalArgumentException("Unknown kind " + filter.kind());
        }
    }

    /**
     * What the conditions of a filter share while they test one row.
     */
    private static final class Row
    {
        private final ByteBuffer key;
        /** {@code null} when the document was given. */
        @Nullable
        private final ByteBuffer text;
        private final JsonMatcher matcher;
        private boolean isParsed;
        @Nullable
        private MatchedDocument document;
        @Nullable
        private IdValue id;

        /** Has either the text or the document. */
        private Row(ByteBuffer key, @Nullable ByteBuffer text, @Nullable MatchedDocument document, JsonMatcher matcher)
        {
            this.key = key;
            this.text = text;
            this.document = document;
            this.isParsed = document != null;
            this.matcher = matcher;
        }

        /**
         * Builds no tree unless {@link #matchedDocument()} was called.
         */
        private boolean isValid()
        {
            if (isParsed)
                return document != null;
            try
            {
                DocumentParser.check(text);
                return true;
            }
            catch (InvalidJsonException e)
            {
                return false;
            }
        }

        /**
         * @return {@code null} if the document is not valid
         */
        @Nullable
        private ObjectValue document()
        {
            MatchedDocument matched = matchedDocument();
            return matched == null ? null : matched.root();
        }

        /**
         * @return {@code null} if the document is not valid
         */
        @Nullable
        private MatchedDocument matchedDocument()
        {
            if (!isParsed)
            {
                isParsed = true;
                document = matcher.parse(text);
            }
            return document;
        }

        private IdValue id(IdType type)
        {
            if (id == null)
                id = type.value(key);
            return id;
        }
    }

    /** What a test looks at, the cheapest first. */
    private enum Cost
    {
        KEY,
        DOCUMENT,
        /** The words of the document. */
        TEXT,
        /** All words of a text in their order. */
        PHRASE
    }

    /**
     * A filter, prepared to test many rows. On a row whose document is not valid the result has no meaning.
     */
    private abstract static class Test
    {
        private final Cost cost;

        private Test(Cost cost)
        {
            this.cost = cost;
        }

        abstract boolean matches(Row row);
    }

    private static final class GroupTest extends Test
    {
        private final boolean isAnd;
        /** The cheapest first. */
        private final Test[] members;

        private GroupTest(boolean isAnd, Test[] members)
        {
            super(members[members.length - 1].cost);
            this.isAnd = isAnd;
            this.members = members;
        }

        @Override
        boolean matches(Row row)
        {
            for (Test member : members)
            {
                if (member.matches(row) != isAnd)
                    return !isAnd;
            }
            return isAnd;
        }
    }

    private static final class PathTest extends Test
    {
        private final PathCondition condition;

        private PathTest(Filter.Condition condition)
        {
            super(Cost.DOCUMENT);
            this.condition = new PathCondition(condition);
        }

        @Override
        boolean matches(Row row)
        {
            ObjectValue document = row.document();
            return document != null && condition.matches(document);
        }
    }

    private static final class ElementTest extends Test
    {
        private final ElementCondition condition;

        private ElementTest(Filter.ElementMatch match, TextPaths textPaths)
        {
            super(ElementCondition.readsWords(match.filter()) ? Cost.TEXT : Cost.DOCUMENT);
            this.condition = new ElementCondition(match, textPaths);
        }

        @Override
        boolean matches(Row row)
        {
            MatchedDocument document = row.matchedDocument();
            return document != null && condition.matches(document.root(), document::countWords);
        }
    }

    private static final class TextTest extends Test
    {
        private final Filter.TextMatch match;

        private TextTest(Filter.TextMatch match)
        {
            super(Cost.TEXT);
            this.match = match;
        }

        @Override
        boolean matches(Row row)
        {
            MatchedDocument document = row.matchedDocument();
            return document != null && match.query().matches(document.text()) != match.isNegated();
        }
    }

    private static final class PhraseTest extends Test
    {
        private final Filter.PhraseMatch match;

        private PhraseTest(Filter.PhraseMatch match)
        {
            super(Cost.PHRASE);
            this.match = match;
        }

        @Override
        boolean matches(Row row)
        {
            MatchedDocument document = row.matchedDocument();
            return document != null && document.hasPhrase(match.phrase()) != match.isNegated();
        }
    }

    /**
     * Equality of the serialized keys, with one or a list, or its negation.
     */
    private static final class KeyTest extends Test
    {
        private final boolean isNegation;
        private final Set<ByteBuffer> keys;

        private KeyTest(Operator operator, Set<ByteBuffer> keys)
        {
            super(Cost.KEY);
            this.isNegation = operator == Operator.NE || operator == Operator.NOT_IN;
            this.keys = keys;
        }

        @Override
        boolean matches(Row row)
        {
            return keys.contains(row.key) != isNegation;
        }
    }

    private static final class KeyRangeTest extends Test
    {
        private final Operator operator;
        private final boolean isNegated;
        private final IdValue bound;
        private final IdType type;

        /**
         * @param type not {@code null}: an expression with a condition on {@code _id} has a type for it
         */
        private KeyRangeTest(Operator operator, IdValue bound, IdType type)
        {
            super(Cost.KEY);
            this.isNegated = operator.isNegatedRange();
            this.operator = isNegated ? operator.negation() : operator;
            this.bound = bound;
            this.type = type;
        }

        @Override
        boolean matches(Row row)
        {
            return isInRange(row.id(type)) != isNegated;
        }

        private boolean isInRange(IdValue id)
        {
            switch (bound.kind())
            {
                case STRING:
                    // the key may not be well-formed UTF-8
                    return accepts(Arrays.compareUnsigned(id.utf8(), bound.utf8()));
                case NUMBER:
                    return id.number() != null && accepts(Numbers.compare(id.number(), bound.number()));
                case BOOLEAN:
                    return accepts(Boolean.compare(id.bool(), bound.bool()));
                case DATE:
                    return accepts(Long.compare(id.millis(), bound.millis()));
                default:
                    throw new IllegalStateException("No order for the kind " + bound.kind());
            }
        }

        private boolean accepts(int order)
        {
            return PathCondition.accepts(operator, order);
        }
    }
}
