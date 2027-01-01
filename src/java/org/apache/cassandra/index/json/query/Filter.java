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
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.geo.PointArea;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextPhrase;
import org.apache.cassandra.index.json.text.TextQuery;

/**
 * An immutable filter without {@code $not} and without constants, or one constant. A {@link Group} has at least two
 * members, none of them a constant.
 * <p>
 * Each of the 40 levels of the expression can give two levels of groups, one of each kind. A method that goes
 * through them can be recursive. That does not hold for the arrays and objects among its literals, see {@link JsonValue}.
 * <p>
 * Filters are not compared: what is kept by filter has the text of the expression as its key.
 */
public abstract class Filter
{
    public enum Kind
    {
        /** Every valid document. */
        EVERY_DOCUMENT,
        NOTHING,
        AND,
        OR,
        CONDITION,
        /** The elements of an {@link ElementMatch}. */
        ELEMENTS,
        /** The words of a {@link TextMatch}. */
        TEXT,
        /** The words of a {@link PhraseMatch}. */
        PHRASE
    }

    static final Filter EVERY_DOCUMENT = new Constant(Kind.EVERY_DOCUMENT);
    static final Filter NOTHING = new Constant(Kind.NOTHING);

    private final Kind kind;

    private Filter(Kind kind)
    {
        this.kind = kind;
    }

    public final Kind kind()
    {
        return kind;
    }

    /**
     * @return the number of conditions that compare with a value or a list, where each word of a text is one
     */
    public int valueCount()
    {
        return 0;
    }

    /**
     * @param ranked a search for the same documents as a part of this filter
     * @return this filter with the terms that it knows in place of the patterns of that part
     */
    public Filter withFoundWords(RankedText ranked)
    {
        return this;
    }

    /**
     * @return the paths and the operators, without the literals, which are user data
     */
    @Override
    public String toString()
    {
        return kind.toString();
    }

    private static final class Constant extends Filter
    {
        private Constant(Kind kind)
        {
            super(kind);
        }
    }

    /**
     * A {@link Kind#AND} or {@link Kind#OR}.
     */
    public static final class Group extends Filter
    {
        private final List<Filter> members;

        /**
         * @param members kept, and must not change
         */
        Group(Kind kind, List<Filter> members)
        {
            super(kind);
            this.members = Collections.unmodifiableList(members);
        }

        public List<Filter> members()
        {
            return members;
        }

        @Override
        public Filter withFoundWords(RankedText ranked)
        {
            List<Filter> changed = new ArrayList<>(members.size());
            boolean isSame = true;
            for (Filter member : members)
            {
                Filter withWords = member.withFoundWords(ranked);
                isSame &= withWords == member;
                changed.add(withWords);
            }
            return isSame ? this : new Group(kind(), changed);
        }

        @Override
        public int valueCount()
        {
            int count = 0;
            for (Filter member : members)
                count += member.valueCount();
            return count;
        }

        @Override
        public String toString()
        {
            return kind().toString() + members;
        }
    }

    /**
     * A filter that one element of the array at a path satisfies, or that none does. In it a path begins at the element, and the empty one is the element itself.
     */
    public static final class ElementMatch extends Filter
    {
        private final String path;
        private final List<String> segments;
        @Nullable
        private final JsonValue.Kind asked;
        private final Filter filter;
        private final boolean isNegated;

        /**
         * @param segments the segments of the path; kept, and must not change
         * @param asked the kind of the elements that can satisfy the filter, {@code null} for all
         * @param isNegated whether it is for all documents in which no element satisfies the filter, also those without an array
         */
        ElementMatch(String path, List<String> segments, @Nullable JsonValue.Kind asked, Filter filter, boolean isNegated)
        {
            super(Kind.ELEMENTS);
            this.path = path;
            this.segments = Collections.unmodifiableList(segments);
            this.asked = asked;
            this.filter = filter;
            this.isNegated = isNegated;
        }

        /**
         * @return the path in the form of {@link EscapedPaths}
         */
        public String path()
        {
            return path;
        }

        /**
         * @return the segments of the path, without escapes
         */
        public List<String> segments()
        {
            return segments;
        }

        /**
         * @return whether the path ends in {@link EscapedPaths#EACH}, so that it can also have an object that satisfies the filter
         */
        public boolean takesObject()
        {
            return !segments.isEmpty() && segments.get(segments.size() - 1).equals(EscapedPaths.EACH);
        }

        /**
         * @return {@link JsonValue.Kind#OBJECT} if the filter names members, {@link JsonValue.Kind#ARRAY} if it names positions, {@code null} if it is about the elements themselves
         */
        @Nullable
        public JsonValue.Kind asked()
        {
            return asked;
        }

        public Filter filter()
        {
            return filter;
        }

        public boolean isNegated()
        {
            return isNegated;
        }

        @Override
        public int valueCount()
        {
            return filter.valueCount();
        }

        @Override
        public String toString()
        {
            return EscapedPaths.quote(path) + (isNegated ? " NOT_" : " ") + kind() + '[' + filter + ']';
        }
    }

    /**
     * The words that a document needs at one or more analyzed paths, or must not have.
     */
    public static final class TextMatch extends Filter
    {
        private final String paths;
        private final TextQuery query;
        private final boolean isNegated;

        /**
         * @param paths as they are written
         * @param isNegated whether it is for all documents that the query doesn't match, also those without a text
         */
        TextMatch(String paths, TextQuery query, boolean isNegated)
        {
            super(Kind.TEXT);
            this.paths = paths;
            this.query = query;
            this.isNegated = isNegated;
        }

        /**
         * @return the paths as they are written, with commas between them
         */
        public String paths()
        {
            return paths;
        }

        public TextQuery query()
        {
            return query;
        }

        @Override
        public Filter withFoundWords(RankedText ranked)
        {
            TextQuery withWords = isNegated ? query : ranked.filter(query);
            return withWords == query ? this : new TextMatch(paths, withWords, false);
        }

        public boolean isNegated()
        {
            return isNegated;
        }

        @Override
        public int valueCount()
        {
            return query.wordCount();
        }

        @Override
        public String toString()
        {
            return EscapedPaths.quote(paths) + (isNegated ? " NOT_" : " ") + kind();
        }
    }

    /**
     * Words that a document needs in the order of a phrase at one analyzed path, or must not have so.
     */
    public static final class PhraseMatch extends Filter
    {
        private final String path;
        private final TextPhrase phrase;
        private final boolean isNegated;

        /**
         * @param path in the form of {@link EscapedPaths}
         * @param isNegated whether it is for all documents without the phrase, also those without a text
         */
        PhraseMatch(String path, TextPhrase phrase, boolean isNegated)
        {
            super(Kind.PHRASE);
            this.path = path;
            this.phrase = phrase;
            this.isNegated = isNegated;
        }

        public String path()
        {
            return path;
        }

        public TextPhrase phrase()
        {
            return phrase;
        }

        public boolean isNegated()
        {
            return isNegated;
        }

        @Override
        public int valueCount()
        {
            return phrase.words().wordCount();
        }

        @Override
        public String toString()
        {
            return EscapedPaths.quote(path) + (isNegated ? " NOT_" : " ") + kind();
        }
    }

    /**
     * An operator on the value at a path.
     */
    public static final class Condition extends Filter
    {
        private final String path;
        private final List<String> segments;
        private final Operator operator;
        private final List<JsonValue> literals;
        @Nullable
        private final StringPattern pattern;
        @Nullable
        private final PointArea area;
        private final List<Operator> ranges;

        /**
         * @param segments the segments of the path; kept, and must not change
         * @param literals kept, and must not change
         */
        Condition(String path, List<String> segments, Operator operator, List<JsonValue> literals)
        {
            this(path, segments, operator, literals, null, null, Collections.emptyList());
        }

        /**
         * @param ranges the operators of {@link #ranges()}, one for each of the literals
         */
        Condition(String path, List<String> segments, Operator operator, List<JsonValue> literals, List<Operator> ranges)
        {
            this(path, segments, operator, literals, null, null, ranges);
        }

        /**
         * @param pattern of an operator that has one, else {@code null}
         * @param area of {@link Operator#GEO_WITHIN}, else {@code null}
         */
        Condition(String path, List<String> segments, Operator operator, List<JsonValue> literals, @Nullable StringPattern pattern, @Nullable PointArea area)
        {
            this(path, segments, operator, literals, pattern, area, Collections.emptyList());
        }

        private Condition(String path, List<String> segments, Operator operator, List<JsonValue> literals, @Nullable StringPattern pattern, @Nullable PointArea area, List<Operator> ranges)
        {
            super(Kind.CONDITION);
            this.path = path;
            this.segments = Collections.unmodifiableList(segments);
            this.operator = operator;
            this.literals = Collections.unmodifiableList(literals);
            this.pattern = pattern;
            this.area = area;
            this.ranges = Collections.unmodifiableList(ranges);
        }

        /**
         * @return the same operator with the same operands at another path
         */
        Condition at(List<String> segments, Operator operator)
        {
            return new Condition(EscapedPaths.join(segments), segments, operator, literals, pattern, area, ranges);
        }

        /**
         * @return the path in the form of {@link EscapedPaths}
         */
        public String path()
        {
            return path;
        }

        /**
         * @return whether the path goes through an element of an array that isn't the first one
         */
        public boolean isAtLaterPosition()
        {
            for (int i = 1; i < segments.size(); i++)
            {
                if (EscapedPaths.arrayPosition(segments.get(i)) > 0)
                    return true;
            }
            return false;
        }

        /**
         * @return the segments of the path, without escapes
         */
        public List<String> segments()
        {
            return segments;
        }

        public Operator operator()
        {
            return operator;
        }

        /**
         * @return the values of the operand: the whole list, also with equal values, for {@link Operator#IN},
         * {@link Operator#ALL} and their negations, never empty; none for {@link Operator#EXISTS}, {@link Operator#NULL},
         * {@link Operator#HAS_VALUE} and their negations; the bounds or the wanted elements for {@link Operator#ELEM_MATCH} and its negation; the bounds or the length for
         * {@link Operator#SIZE} and its negation; one for the others, as it was written when the operator has a {@link #pattern} or an {@link #area}. A number is never unrepresentable,
         * and no value contains a {@code $binary}.
         */
        public List<JsonValue> literals()
        {
            return literals;
        }

        /**
         * @return one of the operands of {@link Operator#SIZE} or of its negation, which can be above every possible size
         */
        public long size(int index)
        {
            if (operator != Operator.SIZE && operator != Operator.NOT_SIZE)
                throw new IllegalStateException("No size for " + operator);
            return (Long) ((NumberValue) literals.get(index)).canonical();
        }

        /**
         * @return the operand of an operator for which {@link Operator#isPattern} is true
         */
        public StringPattern pattern()
        {
            if (pattern == null)
                throw new IllegalStateException("No pattern for " + operator);
            return pattern;
        }

        /**
         * @return how an element of {@link Operator#ELEM_MATCH}, a length of {@link Operator#SIZE} or one of their negations compares with each of the {@link #literals}, one or two
         * operators for which {@link Operator#isRange} is true, or none if it is equal to one of them
         */
        public List<Operator> ranges()
        {
            return ranges;
        }

        /**
         * @return the operand of {@link Operator#GEO_WITHIN}
         */
        public PointArea area()
        {
            if (area == null)
                throw new IllegalStateException("No area for " + operator);
            return area;
        }

        @Override
        public int valueCount()
        {
            return literals.isEmpty() ? 0 : 1;
        }

        @Override
        public String toString()
        {
            return EscapedPaths.quote(path) + ' ' + operator;
        }
    }
}
