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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.IntUnaryOperator;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import com.google.common.primitives.Ints;

import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.ValuePath;
import org.apache.cassandra.index.json.text.InvalidTextQueryException;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextPhrase;
import org.apache.cassandra.index.json.text.TextQuery;

/**
 * Reads the operands that search for words: those of {@code $match} and {@code $phrase} in a filter, and those of a sort by score.
 */
final class TextOperands
{
    static final String MATCH = "$match";
    static final String PHRASE = "$phrase";
    static final String SEARCH = "$search";

    private static final String QUERY = "query";
    private static final String PATH = "path";
    private static final String MATCH_CRITERIA = "matchCriteria";
    private static final String MINIMUM_SHOULD_MATCH = "minimumShouldMatch";
    private static final Pattern SHARE_OF_WORDS = Pattern.compile("-?(100|[1-9]?[0-9])%");
    private static final String FUZZY = "fuzzy";
    private static final String PREFIX = "prefix";
    private static final String MAX_EDITS = "maxEdits";
    private static final String PREFIX_LENGTH = "prefixLength";
    private static final String MAX_EXPANSIONS = "maxExpansions";
    private static final String TYPE = "type";
    private static final String CROSS_FIELDS = "cross_fields";
    /** The default. */
    private static final String BEST_FIELDS_PER_WORD = "best_fields_per_word";
    private static final String BEST_FIELDS = "best_fields";
    private static final String MOST_FIELDS = "most_fields";
    private static final String TIE_BREAKER = "tie_breaker";
    private static final List<String> TYPES = List.of(BEST_FIELDS_PER_WORD, CROSS_FIELDS, BEST_FIELDS, MOST_FIELDS);
    private static final String SLOP = "slop";
    private static final Set<String> PHRASE_KEYS = Set.of(QUERY, SLOP);
    private static final String LIKE = "like";
    private static final String REGEX = "regex";
    private static final String ESCAPE = "escape";
    /** Beside {@link #LIKE}: whether no analyzer normalizes the letters of the pattern. */
    private static final String AS_WRITTEN = "asWritten";
    /** One word that no analyzer changes, or in a filter a list of some, of which one is enough. */
    private static final String WORD = "word";
    private static final Set<String> LIKE_KEYS = Set.of(LIKE, ESCAPE, AS_WRITTEN);
    private static final Set<String> WORD_KEYS = Set.of(WORD, FUZZY);
    private static final Set<String> WORD_SEARCH_KEYS = Set.of(WORD, PATH);
    private static final Set<String> MATCH_KEYS = Set.of(QUERY, MATCH_CRITERIA, MINIMUM_SHOULD_MATCH, FUZZY, PREFIX, TYPE);
    private static final Set<String> SEARCH_KEYS = Set.of(QUERY, PATH, MATCH_CRITERIA, MINIMUM_SHOULD_MATCH, FUZZY, PREFIX, MAX_EXPANSIONS, TYPE, TIE_BREAKER);
    private static final Set<String> FUZZY_KEYS = Set.of(MAX_EDITS, PREFIX_LENGTH, PatternOperands.EXACT_EDITS);
    private static final Map<String, String> UNSUPPORTED_KEYS = Map.of("boost", "a boost of the score");

    private static final int DEFAULT_MAX_EDITS = 2;
    private static final int DEFAULT_PREFIX_LENGTH = 1;

    private final TextPaths paths;

    TextOperands(TextPaths paths)
    {
        this.paths = paths;
    }

    /**
     * @param name the list of paths before the operator
     * @param position of the operand in the expression
     * @return one filter for each path when {@code "type": "best_fields"} is set on several paths, else one filter
     */
    List<Filter> match(String name, JsonValue operand, ValuePath position, boolean isNegated) throws InvalidExpressionException
    {
        Map<String, Float> weights = new LinkedHashMap<>();
        for (String path : name.split(",", -1))
            addPath(weights, path.trim(), 1, position);
        if (operand.kind() == Kind.STRING)
            return Collections.singletonList(textMatch(name, query(((TextValue) operand).text(), weights, true, null, 0, 0, false, false, null, false, 0, false, position), isNegated));

        if (operand.kind() == Kind.OBJECT && ((ObjectValue) operand).get(LIKE) != null)
            return Collections.singletonList(new Filter.TextMatch(name, wordLike((ObjectValue) operand, weights.keySet(), position), isNegated));

        if (operand.kind() == Kind.OBJECT && ((ObjectValue) operand).get(REGEX) != null)
            return Collections.singletonList(new Filter.TextMatch(name, wordRegex((ObjectValue) operand, weights.keySet(), position), isNegated));

        if (operand.kind() == Kind.OBJECT && ((ObjectValue) operand).get(PatternOperands.NEAR) != null)
            return Collections.singletonList(new Filter.TextMatch(name, wordNear((ObjectValue) operand, weights.keySet(), position), isNegated));

        if (operand.kind() == Kind.OBJECT && ((ObjectValue) operand).get(WORD) != null)
            return Collections.singletonList(new Filter.TextMatch(name, wordsAsWritten((ObjectValue) operand, WORD_KEYS, weights, position), isNegated));

        ObjectValue members = members(operand, MATCH_KEYS, "Neither a string nor an object with a " + QUERY, position);
        JsonValue type = members.get(TYPE);
        if (type != null)
        {
            if (type.kind() != Kind.STRING || !BEST_FIELDS.equals(((TextValue) type).text()))
                throw InvalidExpressionException.at(position.member(TYPE), "Must be \"" + BEST_FIELDS + '"');
            if (weights.size() > TextQuery.MAX_PATHS)
                throw InvalidExpressionException.at(position, "A text search has more than " + TextQuery.MAX_PATHS + " paths");
            if (weights.size() > 1)
            {
                List<Filter> filters = new ArrayList<>(weights.size());
                for (String path : weights.keySet())
                    filters.add(textMatch(path, query(members, Map.of(path, 1f), false, position), isNegated));
                return filters;
            }
        }
        return Collections.singletonList(textMatch(name, query(members, weights, false, position), isNegated));
    }

    private static Filter textMatch(String path, TextQuery query, boolean isNegated)
    {
        return query.words().isEmpty() ? (isNegated ? Filter.EVERY_DOCUMENT : Filter.NOTHING) : new Filter.TextMatch(path, query, isNegated);
    }

    /**
     * @param name the list of paths before the operator
     * @param position of the operand in the expression
     * @return a filter for each path, as each cuts the text by itself
     */
    List<Filter> phrase(String name, JsonValue operand, ValuePath position, boolean isNegated) throws InvalidExpressionException
    {
        Map<String, Float> names = new LinkedHashMap<>();
        for (String path : name.split(",", -1))
            addPath(names, path.trim(), 1, position);
        if (names.size() > TextQuery.MAX_PATHS)
            throw InvalidExpressionException.at(position, "A phrase has more than " + TextQuery.MAX_PATHS + " paths");

        String text;
        int slop = 0;
        if (operand.kind() == Kind.STRING)
            text = ((TextValue) operand).text();
        else
        {
            ObjectValue members = members(operand, PHRASE_KEYS, "Neither a string nor an object with a " + QUERY, position);
            text = text(members.get(QUERY), position.member(QUERY));
            slop = integer(members, SLOP, 0, position);
        }
        List<Filter> phrases = new ArrayList<>(names.size());
        for (String path : names.keySet())
        {
            try
            {
                TextPhrase phrase = paths.phrase(text, path, slop);
                if (phrase == null)
                    phrases.add(isNegated ? Filter.EVERY_DOCUMENT : Filter.NOTHING);
                else if (phrase.isOneWord())
                    phrases.add(new Filter.TextMatch(path, phrase.words(), isNegated));
                else
                    phrases.add(new Filter.PhraseMatch(path, phrase, isNegated));
            }
            catch (InvalidTextQueryException e)
            {
                throw InvalidExpressionException.at(position, e.getMessage());
            }
        }
        return phrases;
    }

    /**
     * The order {@code {<path>: <words>}}.
     */
    SortOrder shortSearch(String path, JsonValue text, ValuePath position) throws InvalidExpressionException
    {
        Map<String, Float> weights = new LinkedHashMap<>();
        addPath(weights, path, 1, position);
        return new SortOrder(query(((TextValue) text).text(), weights, false, null, 0, 0, false, false, null, false, 0, false, position), weights.keySet());
    }

    SortOrder search(JsonValue operand, ValuePath position) throws InvalidExpressionException
    {
        boolean isWritten = operand.kind() == Kind.OBJECT && ((ObjectValue) operand).get(WORD) != null;
        boolean isPhrase = operand.kind() == Kind.OBJECT && ((ObjectValue) operand).get("phrase") != null;
        ObjectValue members = isWritten || isPhrase ? (ObjectValue) operand : members(operand, SEARCH_KEYS, "Not an object with a " + QUERY + " and a " + PATH, position);
        JsonValue path = members.get(PATH);
        if (path == null)
            throw InvalidExpressionException.at(position, "No " + PATH);

        Map<String, Float> weights = new LinkedHashMap<>();
        ValuePath pathPosition = position.member(PATH);
        switch (path.kind())
        {
            case STRING:
                addPath(weights, ((TextValue) path).text(), 1, pathPosition);
                break;
            case ARRAY:
                for (int i = 0; i < path.size(); i++)
                    addPath(weights, text(((ArrayValue) path).element(i), pathPosition.element(i)), 1, pathPosition.element(i));
                break;
            case OBJECT:
                for (int i = 0; i < path.size(); i++)
                {
                    String name = ((ObjectValue) path).name(i);
                    addPath(weights, name, weight(((ObjectValue) path).value(i), pathPosition.member(name)), pathPosition.member(name));
                }
                break;
            default:
                throw InvalidExpressionException.at(pathPosition, "Neither a path nor an array of paths nor an object with their weights");
        }
        if (isWritten)
        {
            text(members.get(WORD), position.member(WORD));
            return new SortOrder(wordsAsWritten(members, WORD_SEARCH_KEYS, weights, position), weights.keySet());
        }
        if (isPhrase)
        {
            checkKeys(members, Set.of("phrase", PATH, SLOP), position);
            try
            {
                return new SortOrder(paths.rankedPhrase(text(members.get("phrase"), position.member("phrase")), weights, integer(members, SLOP, 0, position)), weights.keySet());
            }
            catch (InvalidTextQueryException e)
            {
                throw InvalidExpressionException.at(position, e.getMessage());
            }
        }
        TextQuery search = query(members, weights, true, position);
        // the defaults are lowered, down to one word for each
        if (members.get(MAX_EXPANSIONS) != null && search.maxLists() > TextQuery.MAX_LISTS)
            throw InvalidExpressionException.at(position, "The words that are searched for, times the paths, are more than " + TextQuery.MAX_LISTS +
                                                          ". Use fewer words or paths, or a smaller " + MAX_EXPANSIONS);
        return new SortOrder(search, weights.keySet());
    }

    private static ObjectValue members(JsonValue operand, Set<String> keys, String error, ValuePath position) throws InvalidExpressionException
    {
        if (operand.kind() != Kind.OBJECT || ((ObjectValue) operand).get(QUERY) == null)
            throw InvalidExpressionException.at(position, error);
        ObjectValue members = (ObjectValue) operand;
        checkKeys(members, keys, position);
        return members;
    }

    private static void checkKeys(ObjectValue members, Set<String> keys, ValuePath position) throws InvalidExpressionException
    {
        for (int i = 0; i < members.size(); i++)
        {
            String name = members.name(i);
            if (UNSUPPORTED_KEYS.containsKey(name))
                throw QueryExpressionParser.unsupported(UNSUPPORTED_KEYS.get(name), position.member(name));
            if (!keys.contains(name))
                throw InvalidExpressionException.at(position.member(name), "Unknown key");
        }
    }

    /**
     * @return how the parts of a word at several paths are put together
     */
    private static String type(ObjectValue members, ValuePath position) throws InvalidExpressionException
    {
        JsonValue type = members.get(TYPE);
        if (type == null)
            return BEST_FIELDS_PER_WORD;
        String name = type.kind() == Kind.STRING ? ((TextValue) type).text() : "";
        if (!TYPES.contains(name))
            throw InvalidExpressionException.at(position.member(TYPE), "None of \"" + String.join("\", \"", TYPES) + '"');
        return name;
    }

    /**
     * @return which part of what a word adds at a path that isn't its best one counts too
     */
    private static float shareOfOtherPaths(ObjectValue members, String type, ValuePath position) throws InvalidExpressionException
    {
        JsonValue tieBreaker = members.get(TIE_BREAKER);
        if (tieBreaker == null)
            return type.equals(MOST_FIELDS) ? 1 : 0;
        float share = weight(tieBreaker, position.member(TIE_BREAKER));
        if (!(share >= 0 && share <= 1))
            throw InvalidExpressionException.at(position.member(TIE_BREAKER), "Not from 0 to 1");
        return share;
    }

    /**
     * @return by the number of words, how many of them a document needs
     */
    private static IntUnaryOperator minWords(JsonValue minimum, ValuePath position) throws InvalidExpressionException
    {
        if (minimum.kind() == Kind.STRING && SHARE_OF_WORDS.matcher(((TextValue) minimum).text()).matches())
        {
            String text = ((TextValue) minimum).text();
            int percent = Integer.parseInt(text.substring(0, text.length() - 1));
            return words -> Math.max(1, percent < 0 ? words + words * percent / 100 : words * percent / 100);
        }
        Number number = minimum.kind() == Kind.NUMBER ? ((NumberValue) minimum).canonical() : null;
        if (!(number instanceof Long))
            throw InvalidExpressionException.at(position, "Neither an integer nor a share of the words from \"-100%\" to \"100%\"");
        int least = Ints.saturatedCast((Long) number);
        return words -> least > 0 ? least : least == 0 ? 1 : (int) Math.max(1L, (long) words + least);
    }

    private TextQuery query(ObjectValue members, Map<String, Float> weights, boolean isRanked, ValuePath position)
    throws InvalidExpressionException
    {
        JsonValue criteria = members.get(MATCH_CRITERIA);
        boolean isAll = !isRanked;
        if (criteria != null)
        {
            String text = criteria.kind() == Kind.STRING ? ((TextValue) criteria).text() : "";
            isAll = text.equals("all");
            if (!isAll && !text.equals("any"))
                throw InvalidExpressionException.at(position.member(MATCH_CRITERIA), "Neither \"any\" nor \"all\"");
        }

        IntUnaryOperator minWords = null;
        JsonValue minimum = members.get(MINIMUM_SHOULD_MATCH);
        if (minimum != null)
        {
            if (criteria != null)
                throw InvalidExpressionException.at(position.member(MINIMUM_SHOULD_MATCH), "Not beside " + MATCH_CRITERIA);
            minWords = minWords(minimum, position.member(MINIMUM_SHOULD_MATCH));
        }

        JsonValue prefix = members.get(PREFIX);
        if (prefix != null && prefix.kind() != Kind.BOOLEAN)
            throw InvalidExpressionException.at(position.member(PREFIX), "Not a boolean");

        Fuzziness fuzziness = new Fuzziness(members.get(FUZZY), position.member(FUZZY));
        boolean hasPrefix = prefix != null && ((BooleanValue) prefix).value();
        if (members.get(MAX_EXPANSIONS) != null && fuzziness.maxEdits == 0 && !hasPrefix)
            throw InvalidExpressionException.at(position.member(MAX_EXPANSIONS), "Only for " + FUZZY + " and " + PREFIX);
        String type = type(members, position);
        return query(text(members.get(QUERY), position.member(QUERY)), weights, isAll, minWords, fuzziness.maxEdits, fuzziness.prefixLength, fuzziness.areEditsExact, hasPrefix,
                     members.get(MAX_EXPANSIONS) == null ? null : integer(members, MAX_EXPANSIONS, 0, position), type.equals(CROSS_FIELDS),
                     shareOfOtherPaths(members, type, position), type.equals(BEST_FIELDS) || type.equals(MOST_FIELDS), position);
    }

    private TextQuery query(String text, Map<String, Float> weights, boolean isAll, @Nullable IntUnaryOperator minWords, int maxEdits, int prefixLength, boolean areEditsExact, boolean hasPrefix,
                            @Nullable Integer maxExpansions, boolean isCrossFields, float shareOfOtherPaths, boolean isOfOnePath, ValuePath position) throws InvalidExpressionException
    {
        try
        {
            return paths.query(text, Collections.unmodifiableMap(weights),
                               new TextQuery.Options(isAll, minWords, maxEdits, prefixLength, areEditsExact, hasPrefix, maxExpansions, isCrossFields, shareOfOtherPaths, isOfOnePath));
        }
        catch (InvalidTextQueryException e)
        {
            throw InvalidExpressionException.at(position, e.getMessage());
        }
    }

    /** The operand of {@link #FUZZY}. */
    private static final class Fuzziness
    {
        private final int maxEdits;
        private final int prefixLength;
        private final boolean areEditsExact;

        private Fuzziness(@Nullable JsonValue operand, ValuePath position) throws InvalidExpressionException
        {
            if (operand == null)
            {
                maxEdits = 0;
                prefixLength = 0;
                areEditsExact = false;
                return;
            }
            if (operand.kind() != Kind.OBJECT)
                throw InvalidExpressionException.at(position, "Not an object");
            ObjectValue options = (ObjectValue) operand;
            checkKeys(options, FUZZY_KEYS, position);
            maxEdits = integer(options, MAX_EDITS, DEFAULT_MAX_EDITS, position);
            if (maxEdits == 0)
                throw InvalidExpressionException.at(position.member(MAX_EDITS), "Neither 1 nor 2");
            prefixLength = integer(options, PREFIX_LENGTH, DEFAULT_PREFIX_LENGTH, position);
            JsonValue exact = options.get(PatternOperands.EXACT_EDITS);
            areEditsExact = exact != null && PatternOperands.bool(exact, position.member(PatternOperands.EXACT_EDITS));
        }
    }

    private TextQuery wordsAsWritten(ObjectValue members, Set<String> keys, Map<String, Float> weights, ValuePath position) throws InvalidExpressionException
    {
        checkKeys(members, keys, position);
        JsonValue operand = members.get(WORD);
        List<String> words = new ArrayList<>();
        if (operand.kind() == Kind.ARRAY)
        {
            for (int i = 0; i < operand.size(); i++)
                words.add(text(((ArrayValue) operand).element(i), position.member(WORD).element(i)));
        }
        else
            words.add(text(operand, position.member(WORD)));
        Fuzziness fuzziness = new Fuzziness(members.get(FUZZY), position.member(FUZZY));
        try
        {
            return paths.wordsAsWritten(words, weights, new TextQuery.Options(true, fuzziness.maxEdits, fuzziness.prefixLength, fuzziness.areEditsExact, false, null, false, 0, false));
        }
        catch (InvalidTextQueryException e)
        {
            throw InvalidExpressionException.at(position, e.getMessage());
        }
    }

    private TextQuery wordNear(ObjectValue members, Set<String> names, ValuePath position) throws InvalidExpressionException
    {
        int maxEdits = PatternOperands.maxEditsOfNear(members, position);
        try
        {
            return paths.wordNear(text(members.get(PatternOperands.NEAR), position.member(PatternOperands.NEAR)), maxEdits, names);
        }
        catch (InvalidTextQueryException e)
        {
            throw InvalidExpressionException.at(position, e.getMessage());
        }
    }

    private TextQuery wordRegex(ObjectValue members, Set<String> names, ValuePath position) throws InvalidExpressionException
    {
        for (int i = 0; i < members.size(); i++)
        {
            if (!members.name(i).equals(REGEX))
                throw InvalidExpressionException.at(position.member(members.name(i)), "Not beside " + REGEX);
        }
        try
        {
            return paths.wordRegex(text(members.get(REGEX), position.member(REGEX)), names);
        }
        catch (InvalidTextQueryException e)
        {
            throw InvalidExpressionException.at(position, e.getMessage());
        }
    }

    private TextQuery wordLike(ObjectValue members, Set<String> names, ValuePath position) throws InvalidExpressionException
    {
        for (int i = 0; i < members.size(); i++)
        {
            if (!LIKE_KEYS.contains(members.name(i)))
                throw InvalidExpressionException.at(position.member(members.name(i)), "Not beside " + LIKE);
        }
        String pattern = text(members.get(LIKE), position.member(LIKE));
        String escape = members.get(ESCAPE) == null ? null : text(members.get(ESCAPE), position.member(ESCAPE));
        boolean isWritten = members.get(AS_WRITTEN) != null && PatternOperands.bool(members.get(AS_WRITTEN), position.member(AS_WRITTEN));
        try
        {
            return paths.wordLike(pattern, escape, isWritten, names);
        }
        catch (InvalidTextQueryException e)
        {
            throw InvalidExpressionException.at(position, e.getMessage());
        }
    }

    private static int integer(ObjectValue members, String name, int defaultValue, ValuePath position) throws InvalidExpressionException
    {
        JsonValue value = members.get(name);
        if (value == null)
            return defaultValue;
        Number number = value.kind() == Kind.NUMBER ? ((NumberValue) value).canonical() : null;
        if (!(number instanceof Long) || (Long) number < 0 || (Long) number > Integer.MAX_VALUE)
            throw InvalidExpressionException.at(position.member(name), "Not an integer of 0 or more");
        return number.intValue();
    }

    private static void addPath(Map<String, Float> weights, String name, float weight, ValuePath position) throws InvalidExpressionException
    {
        String path;
        try
        {
            List<String> segments = EscapedPaths.split(name);
            if (segments.contains("*"))
                throw InvalidExpressionException.at(position, "A path of a search can't have a wildcard");
            path = EscapedPaths.join(segments);
        }
        catch (IllegalArgumentException e)
        {
            throw InvalidExpressionException.at(position, e.getMessage());
        }
        if (path.isEmpty())
            throw InvalidExpressionException.at(position, "Empty path");
        if (weights.put(path, weight) != null)
            throw InvalidExpressionException.at(position, "Repeated path");
    }

    private static String text(JsonValue value, ValuePath position) throws InvalidExpressionException
    {
        if (value.kind() != Kind.STRING)
            throw InvalidExpressionException.at(position, "Not a string");
        return ((TextValue) value).text();
    }

    private static float weight(JsonValue value, ValuePath position) throws InvalidExpressionException
    {
        Number number = value.kind() == Kind.NUMBER ? ((NumberValue) value).canonical() : null;
        if (number == null)
            throw InvalidExpressionException.at(position, "Not a number");
        return number.floatValue();
    }
}
