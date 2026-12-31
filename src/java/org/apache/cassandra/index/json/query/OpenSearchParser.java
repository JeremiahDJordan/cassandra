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

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import com.google.common.base.CharMatcher;

import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.text.InvalidTextQueryException;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextPhrase;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.service.ClientWarn;

import static org.apache.cassandra.index.json.query.SearchWriter.and;
import static org.apache.cassandra.index.json.query.SearchWriter.condition;
import static org.apache.cassandra.index.json.query.SearchWriter.list;
import static org.apache.cassandra.index.json.query.SearchWriter.not;
import static org.apache.cassandra.index.json.query.SearchWriter.object;
import static org.apache.cassandra.index.json.query.SearchWriter.or;
import static org.apache.cassandra.index.json.query.SearchWriter.string;
import static org.apache.cassandra.index.json.query.SearchWriter.value;

/** Writes the conditions and order of an OpenSearch search as one expression for the index. */
public final class OpenSearchParser
{
    private static final String ALL = object();
    private static final String NONE = or(List.of());
    private static final String KEYWORD = ".keyword";
    private static final Pattern DISTANCE = Pattern.compile("([+]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[Ee][+-]?[0-9]+)?)\\s*([a-zA-Z]*)");

    private enum Score
    {
        QUERY, DIRECT, NESTED, FILTER
    }

    @Nullable
    private final TextPaths texts;
    private final Supplier<ColumnMetadata> vectorColumn;
    private final int limit;
    private final boolean count;
    private final Set<String> warned = new HashSet<>();
    private int clauses;
    @Nullable
    private String sort;
    private boolean byScore;
    private boolean ranked;
    /** Where documents get a higher score the more of several clauses they match. */
    @Nullable
    private String alternatives;
    private boolean knn;

    public OpenSearchParser(@Nullable TextPaths texts, Supplier<ColumnMetadata> vectorColumn, int limit, boolean count)
    {
        this.texts = texts;
        this.vectorColumn = vectorColumn;
        this.limit = limit;
        this.count = count;
    }

    /**
     * @param conditions written for paths in the CQL statement
     * @param conditionCount the number before grouping them
     * @param order written for ORDER BY on paths
     * @param hasOrdering whether another index orders the rows
     * @return the expression for the index, or null for a client of the internal form
     */
    @Nullable
    public ByteBuffer translate(ByteBuffer input, List<String> conditions, int conditionCount, @Nullable String order, boolean hasOrdering)
    {
        ObjectValue root;
        try
        {
            root = QueryExpressionParser.read(input, DocumentLimits.WRITE.maxNumberLength);
        }
        catch (InvalidExpressionException e)
        {
            throw new InvalidRequestException(e.getMessage());
        }
        if (root.get("query") == null && !isOpenSearchSort(root))
            return null;

        for (int i = 0; i < root.size(); i++)
        {
            String key = root.name(i);
            switch (key)
            {
                case "query":
                case "sort":
                    break;
                case "track_scores":
                    if (bool(root.get(key), key))
                        throw unsupported(key, key);
                    break;
                case "size":
                    throw error(key, "Use LIMIT in CQL instead of size");
                case "from":
                    throw error(key, "Use OFFSET in CQL instead of from");
                case "_source":
                    throw error(key, "Select the columns in CQL instead of using _source");
                case "aggs":
                case "aggregations":
                    throw error(key, "Use FACET in CQL instead of " + key);
                case "track_total_hits":
                    throw error(key, "Use count(*) in CQL instead of track_total_hits");
                default:
                    throw unsupported(key, key);
            }
        }
        clauses = conditionCount;
        if (root.get("sort") != null)
        {
            sort = sort(root.get("sort"));
            if ((sort != null || byScore) && (order != null || hasOrdering))
                throw new InvalidRequestException(JsonExpression.TWO_ORDERS);
        }
        boolean filters = sort != null || order != null || hasOrdering;
        List<String> all = new ArrayList<>(conditions);
        if (root.get("query") != null)
        {
            String query = clause(root.get("query"), "query", 0, filters ? Score.FILTER : Score.QUERY);
            if (!query.equals(ALL))
                all.add(query);
        }
        if (ranked && alternatives != null)
            throw error(alternatives, "Only one query can rank, and these add to its score. Move them to filter, or add a sort");
        if (knn && conditionCount != 0)
            throw error("query", "Put the conditions into knn.filter");
        return SearchWriter.expression(all.isEmpty() ? null : and(all), order == null ? sort : order);
    }

    private static boolean isOpenSearchSort(ObjectValue root)
    {
        JsonValue sort = root.get("sort");
        if (sort == null || root.get("filter") != null || root.get("v") != null)
            return false;
        if (sort.kind() != Kind.OBJECT)
            return sort.kind() == Kind.STRING || sort.kind() == Kind.ARRAY;
        ObjectValue fields = (ObjectValue) sort;
        boolean hasOrder = false;
        for (int i = 0; i < fields.size(); i++)
        {
            if (fields.name(i).startsWith("$"))
                return false;
            JsonValue field = fields.value(i);
            if (field.kind() == Kind.NUMBER)
                return false;
            if (field.kind() == Kind.OBJECT || field.kind() == Kind.STRING && Set.of("asc", "desc").contains(((TextValue) field).text().toLowerCase(Locale.ROOT)))
                hasOrder = true;
        }
        return hasOrder;
    }

    private String clause(JsonValue query, String at, int depth, Score score)
    {
        if (depth > FilterLimits.MAX_DEPTH)
            throw error(at, "More than " + FilterLimits.MAX_DEPTH + " nested queries");
        if (++clauses > FilterLimits.MAX_CLAUSES)
            throw error(at, "More than " + FilterLimits.MAX_CLAUSES + " clauses");
        ObjectValue clause = single(query, at);
        String kind = clause.name(0);
        at += '.' + kind;
        ObjectValue body = asObject(clause.value(0), at);
        switch (kind)
        {
            case "bool":
                return bool(body, at, depth, score);
            case "match_all":
            case "match_none":
                options(body, at);
                return kind.equals("match_all") ? ALL : NONE;
            case "exists":
                options(body, at, "field");
                String name = text(body.get("field"), at + ".field");
                if (name.contains("*"))
                    throw unsupported(at + ".field", "A wildcard in the field name");
                return condition(field(name, at + ".field").path, "$hasValue", "true");
            case "ids":
                options(body, at, "values");
                return terms(new Field("_id", "_id", -1), body.get("values"), at + ".values");
            case "terms":
                String key = fieldName(body, at, "value_type");
                options(body, at, key, "value_type");
                defaultValue(body, at, "value_type", "default");
                return terms(field(key, at + '.' + key), body.get(key), at + '.' + key);
            case "multi_match":
                return match(kind, body, null, at, score);
            case "geo_distance":
            case "geo_bounding_box":
            case "geo_polygon":
                return geo(kind, body, at);
            case "knn":
                return knn(body, at, depth, score);
            case "range":
            case "match":
            case "match_phrase":
            case "match_bool_prefix":
            case "term":
            case "fuzzy":
            case "prefix":
            case "wildcard":
            case "regexp":
                single(body, at);
                at += '.' + body.name(0);
                Field field = field(body.name(0), at);
                JsonValue operand = body.value(0);
                if (kind.equals("range"))
                    return range(field, asObject(operand, at), at);
                if (kind.startsWith("match"))
                    return match(kind, longForm(operand, "query"), field, at, score);
                return term(kind, field, longForm(operand, "value"), at, score);
            default:
                throw unsupported(at, kind);
        }
    }

    private String bool(ObjectValue body, String at, int depth, Score score)
    {
        options(body, at, "must", "filter", "must_not", "should", "minimum_should_match", "adjust_pure_negative");
        defaultValue(body, at, "adjust_pure_negative", true);
        int must = size(body.get("must"));
        int filter = size(body.get("filter"));
        int should = size(body.get("should"));
        boolean required = must + filter > 0;
        int minimum = integer(body, "minimum_should_match", at, required ? 0 : 1, 0, 1);
        if (should > 0 && required && minimum == 0)
            throw error(at + ".should", "Beside must or filter, should needs minimum_should_match of 1");

        Score direct = score == Score.FILTER ? Score.FILTER : score == Score.QUERY ? Score.DIRECT : Score.NESTED;
        Score optional = !required && should == 1 ? direct : score == Score.FILTER ? Score.FILTER : Score.NESTED;
        List<String> all = new ArrayList<>();
        add(all, body.get("must"), at + ".must", depth, direct, false);
        add(all, body.get("filter"), at + ".filter", depth, Score.FILTER, false);
        add(all, body.get("must_not"), at + ".must_not", depth, Score.FILTER, true);
        if (should > 0)
        {
            List<String> any = new ArrayList<>(should);
            add(any, body.get("should"), at + ".should", depth, optional, false);
            all.add(or(any));
            if (should > 1 && score != Score.FILTER && !count)
                alternatives = at + ".should";
        }
        if (knn && must + should + filter + size(body.get("must_not")) != 1)
            throw error(at, "Put the other conditions into knn.filter");
        // also with must_not alone
        if (should == 0 && !all.isEmpty() && minimum == 1 && body.get("minimum_should_match") != null)
            return NONE;
        // what ranks is there as one for all documents
        all.removeAll(List.of(ALL));
        return all.isEmpty() ? ALL : and(all);
    }

    private static int size(@Nullable JsonValue clauses)
    {
        return clauses == null || clauses.kind() == Kind.NULL ? 0 : clauses.kind() == Kind.ARRAY ? clauses.size() : 1;
    }

    private void add(List<String> conditions, JsonValue clauses, String at, int depth, Score score, boolean negate)
    {
        for (int i = 0; i < size(clauses); i++)
        {
            String part = clauses.kind() == Kind.ARRAY ? clause(((ArrayValue) clauses).element(i), at + '[' + i + ']', depth + 1, score)
                                                     : clause(clauses, at, depth + 1, score);
            conditions.add(negate ? not(part) : part);
        }
    }

    private boolean ranks(Score score, String at)
    {
        if (score == Score.FILTER || count)
            return false;
        if (score == Score.NESTED || ranked || knn)
            throw error(at, "Only one query can rank. Move it to filter, or add a sort");
        ranked = true;
        return true;
    }

    private static final class Field
    {
        final String name;
        final String path;
        final int text;

        Field(String name, String path, int text)
        {
            this.name = name;
            this.path = path;
            this.text = text;
        }
    }

    private Field field(String name, String at)
    {
        if (name.contains("$"))
            throw error(at, "Field names can't contain $");
        if (name.equals("_id") || name.startsWith("_id."))
            throw error(at, "Use ids for the key");
        List<String> names = Arrays.asList(name.split("\\.", -1));
        String path;
        try
        {
            path = SearchWriter.path(names);
        }
        catch (InvalidRequestException e)
        {
            throw error(at, e.getMessage());
        }
        int text = texts == null ? -1 : texts.indexOf(path);
        if (text < 0 && texts != null && path.endsWith(KEYWORD))
        {
            String parent = path.substring(0, path.length() - KEYWORD.length());
            if (texts.indexOf(parent) >= 0)
                path = parent;
        }
        if (text >= 0 && (names.contains("*") || path.contains(",") || !path.trim().equals(path)))
            throw unsupported(at, "A wildcard, comma or surrounding space in a text path");
        return new Field(name, path, text);
    }

    private String terms(Field field, JsonValue values, String at)
    {
        if (!(values instanceof ArrayValue))
            throw error(at, "Expected an array of values");
        int max = field.text < 0 ? FilterLimits.DEFAULT.maxInValues : TextQuery.MAX_WORDS;
        if (values.size() > max)
            throw error(at, "More than " + max + " values");
        List<String> parts = new ArrayList<>(values.size());
        for (int i = 0; i < values.size(); i++)
        {
            JsonValue item = ((ArrayValue) values).element(i);
            String position = at + '[' + i + ']';
            if (field.text < 0)
                parts.add(scalar(item, position));
            else
            {
                String word = asText(item, position);
                warn(field, word, false);
                if (!word.isEmpty())
                    parts.add(string(word));
            }
        }
        if (parts.isEmpty())
            return NONE;
        return field.text < 0 ? condition(field.path, "$in", list(parts)) : condition(field.path, "$match", object("word", list(parts)));
    }

    private static String range(Field field, ObjectValue body, String at)
    {
        if (field.text >= 0)
            throw error(at, "For a range on a text field use " + field.name + KEYWORD);
        if (body.get("from") != null || body.get("to") != null)
            throw error(at + (body.get("from") != null ? ".from" : ".to"), "Use gt, gte, lt or lte instead of from and to");
        options(body, at, "gt", "gte", "lt", "lte", "relation");
        defaultValue(body, at, "relation", "INTERSECTS");
        String[] bounds = new String[4];
        Kind kind = null;
        for (String key : List.of("gt", "gte", "lt", "lte"))
        {
            JsonValue bound = body.get(key);
            if (bound == null || bound.kind() == Kind.NULL)
                continue;
            int offset = key.startsWith("g") ? 0 : 2;
            if (bounds[offset] != null)
                throw error(at + '.' + key, "Two bounds on the same side of a range");
            if (kind != null && kind != bound.kind())
                throw error(at + '.' + key, "The bounds have different types");
            kind = bound.kind();
            bounds[offset] = '$' + key;
            bounds[offset + 1] = scalar(bound, at + '.' + key);
        }
        if (kind == null)
            return condition(field.path, "$hasValue", "true");
        // Both bounds have to hold for the same element.
        String range = object(bounds);
        return or(List.of(object(field.path, range), condition(field.path, "$elemMatch", range)));
    }

    private String term(String kind, Field field, ObjectValue body, String at, Score score)
    {
        boolean fuzzy = kind.equals("fuzzy");
        boolean term = kind.equals("term");
        boolean regexp = kind.equals("regexp");
        String alias = term || fuzzy ? "term" : kind.equals("wildcard") ? "wildcard" : kind.equals("prefix") ? "prefix" : "value";
        if (fuzzy)
        {
            options(body, at, "value", alias, "fuzziness", "prefix_length", "transpositions");
            defaultValue(body, at, "transpositions", true);
            if (score != Score.FILTER && !count)
                throw error(at, "A fuzzy query can't rank. Move it to filter, or add a sort");
        }
        else
        {
            if (term)
                options(body, at, "value", alias, "case_insensitive");
            else
            {
                if (regexp)
                {
                    options(body, at, "value", "case_insensitive", "rewrite", "flags", "flags_value", "max_determinized_states");
                    defaultValue(body, at, "flags", "ALL");
                    defaultValue(body, at, "flags_value", 255);
                    defaultValue(body, at, "max_determinized_states", 10_000);
                }
                else
                    options(body, at, "value", alias, "case_insensitive", "rewrite");
                defaultValue(body, at, "rewrite", "constant_score_blended");
            }
            defaultValue(body, at, "case_insensitive", false);
        }
        if (!alias.equals("value") && body.get(alias) != null && body.get("value") != null)
            throw error(at + '.' + alias, "Two values for " + kind);
        String parameter = body.get("value") == null ? alias : "value";
        JsonValue operand = body.get(parameter);
        if (term && field.text < 0)
            return condition(field.path, "$eq", scalar(operand, at + '.' + parameter));

        String word = asText(operand, at + '.' + parameter);
        warn(field, word, !term && !fuzzy);
        if (term || fuzzy)
        {
            int edits = fuzzy ? edits(body, at, -1) : 0;
            int prefix = integer(body, "prefix_length", at, 0, 0, TextQuery.MAX_PREFIX_LENGTH);
            // as in a text of several words
            if (word.codePointCount(0, word.length()) > StringPattern.MAX_WORD_CHARACTERS)
                edits = 0;
            if (field.text < 0)
                return word.isEmpty() || edits == 0 ? condition(field.path, "$eq", string(word))
                                                   : condition(field.path, "$fuzzy", fuzzy(word, edits, prefix));
            boolean rank = term && ranks(score, at);
            if (word.isEmpty())
                return NONE;
            if (rank)
            {
                sort = object("$search", object("word", string(word), "path", string(field.path)));
                return ALL;
            }
            return condition(field.path, "$match", object("word", string(word), "fuzzy", fuzzy(null, edits, prefix)));
        }

        if (regexp)
        {
            for (int i = 0; i < word.length(); i++)
            {
                if (word.charAt(i) == '\\')
                    i++;
                else if ("~&@#<>".indexOf(word.charAt(i)) >= 0)
                    throw unsupported(at, "This regexp operator");
            }
            return regex(field, word);
        }

        boolean prefix = kind.equals("prefix");
        if (!prefix && word.isEmpty())
            return NONE;
        String like = like(word, prefix);
        if (field.text >= 0)
            return condition(field.path, "$match", object("like", string(like), "escape", string("\\"), "asWritten", "true"));
        if (CharMatcher.is('%').matchesAllOf(like))
            return regex(field, ".*");
        return object(field.path, object("$like", string(like), "$escape", string("\\")));
    }

    private static String regex(Field field, String pattern)
    {
        return field.text < 0 ? condition(field.path, "$regexp", string(pattern))
                              : condition(field.path, "$match", object("regex", string(pattern)));
    }

    private static String like(String pattern, boolean prefix)
    {
        StringBuilder like = new StringBuilder();
        for (int i = 0; i < pattern.length(); i++)
        {
            char c = pattern.charAt(i);
            if (!prefix && (c == '*' || c == '?'))
                like.append(c == '*' ? '%' : '_');
            else
            {
                if (!prefix && c == '\\' && i + 1 < pattern.length())
                    c = pattern.charAt(++i);
                if (c == '%' || c == '_' || c == '\\')
                    like.append('\\');
                like.append(c);
            }
        }
        return prefix ? like.append('%').toString() : like.toString();
    }

    private void warn(Field field, String word, boolean pattern)
    {
        if (field.text < 0 || warned.contains(field.path))
            return;
        if (pattern ? texts.changesLetters(field.text, word) : !texts.isWord(field.text, word))
        {
            warned.add(field.path);
            ClientWarn.instance.warn("The analyzer of " + field.name + " doesn't keep this text as written. Use " + field.name + KEYWORD + " for the whole value or match for words");
        }
    }

    /** -1 for AUTO, 0 for none. */
    private static int edits(ObjectValue body, String at, int defaultValue)
    {
        JsonValue edits = body.get("fuzziness");
        if (edits == null)
            return defaultValue;
        if (edits.kind() == Kind.STRING && "AUTO".equalsIgnoreCase(((TextValue) edits).text()))
            return -1;
        return integer(body, "fuzziness", at, defaultValue, 0, StringPattern.MAX_EDITS);
    }

    @Nullable
    private static String fuzzy(@Nullable String value, int edits, int prefix)
    {
        return edits == 0 ? null : object("value", value == null ? null : string(value),
                                          "maxEdits", Integer.toString(edits == -1 ? 2 : edits),
                                          "prefixLength", Integer.toString(prefix),
                                          "exactEdits", edits == -1 ? null : "true");
    }

    private String match(String kind, ObjectValue body, @Nullable Field field, String at, Score score)
    {
        boolean multi = field == null;
        String type = multi ? option(body, "type", at, "best_fields") : "best_fields";
        if (type.equals("boolean"))
            type = "best_fields";
        if (!List.of("best_fields", "most_fields", "cross_fields", "best_fields_per_word", "phrase", "bool_prefix").contains(type))
            throw unsupported(at + ".type", "This multi_match type");

        boolean phrase = type.equals("phrase") || kind.equals("match_phrase");
        boolean most = type.equals("most_fields") || type.equals("bool_prefix");
        boolean prefix = type.equals("bool_prefix") || kind.equals("match_bool_prefix");
        if (multi)
        {
            options(body, at, "query", "fields", "type", "tie_breaker", "operator", "minimum_should_match", "slop", "fuzziness", "prefix_length",
                    "max_expansions", "fuzzy_transpositions", "lenient", "zero_terms_query", "auto_generate_synonyms_phrase_query", "prefix");
            if (body.get("prefix") != null)
            {
                if (!type.equals("best_fields_per_word"))
                    throw unsupported(at + ".prefix", "prefix without best_fields_per_word");
                prefix = bool(body.get("prefix"), at + ".prefix");
            }
        }
        else if (phrase)
            options(body, at, "query", "slop", "zero_terms_query");
        else if (prefix)
            options(body, at, "query", "operator", "minimum_should_match", "fuzziness", "prefix_length", "max_expansions", "fuzzy_transpositions");
        else
            options(body, at, "query", "operator", "minimum_should_match", "fuzziness", "prefix_length", "max_expansions", "fuzzy_transpositions",
                    "lenient", "zero_terms_query", "auto_generate_synonyms_phrase_query");

        defaultValue(body, at, "zero_terms_query", "none");
        defaultValue(body, at, "lenient", false);
        defaultValue(body, at, "auto_generate_synonyms_phrase_query", true);
        defaultValue(body, at, "fuzzy_transpositions", true);
        String operator = option(body, "operator", at, "or");
        if (!operator.equals("or") && !operator.equals("and"))
            throw error(at + ".operator", "Expected AND or OR");
        boolean all = operator.equals("and");
        if (body.get("minimum_should_match") != null && (all || phrase))
            throw unsupported(at + ".minimum_should_match", "minimum_should_match with AND or phrase");
        if (phrase && all)
            throw unsupported(at + ".operator", "AND with phrase");
        if ((phrase || type.equals("cross_fields")) && body.get("fuzziness") != null)
            throw unsupported(at + ".fuzziness", "fuzziness for phrase or cross_fields");
        if (!phrase && body.get("slop") != null)
            throw unsupported(at + ".slop", "slop without a phrase");

        int edits = edits(body, at, 0);
        int length = integer(body, "prefix_length", at, 0, 0, TextQuery.MAX_PREFIX_LENGTH);
        if (length > 0 && edits == 0)
            throw unsupported(at + ".prefix_length", "prefix_length without fuzziness");
        JsonValue query = body.get("query");
        if (!multi && field.text < 0)
        {
            if (!kind.equals("match") || edits != 0 || body.get("max_expansions") != null || body.get("minimum_should_match") != null)
                throw unsupported(at, "This match on a field outside text_paths");
            return condition(field.path, "$eq", scalar(query, at));
        }

        Map<String, Float> paths = multi ? paths(body.get("fields"), at + ".fields") : Map.of(field.path, 1f);
        String names = SearchWriter.textPaths(new ArrayList<>(paths.keySet()));
        String words = asText(query, at + ".query");
        boolean rank = ranks(score, at);
        String tie = null;
        if (body.get("tie_breaker") != null)
        {
            double share = finite(body.get("tie_breaker"), at + ".tie_breaker");
            if (type.equals("best_fields") && share != 0 || most && share != 1 || phrase && share != 0 || share < 0 || share > 1)
                throw unsupported(at + ".tie_breaker", "This tie_breaker for " + type);
            if (!most && !phrase && !type.equals("best_fields"))
                tie = Double.toString(share);
        }

        int first = texts.indexOf(paths.keySet().iterator().next());
        prefix = prefix && texts.endsInWord(first, words);
        String expansions = null;
        if (body.get("max_expansions") != null)
        {
            if (score == Score.FILTER || score == Score.NESTED || edits == 0 && !prefix)
                throw unsupported(at + ".max_expansions", "max_expansions without a ranked fuzzy or prefix search");
            int max = prefix && edits == 0 ? TextQuery.MAX_EXPANSIONS : TextQuery.MAX_EXPANSIONS_OF_FUZZY;
            expansions = Integer.toString(integer(body, "max_expansions", at, 0, 1, max));
        }
        if (phrase)
        {
            // A phrase needs the number of matching positions to rank.
            if (rank)
                throw unsupported(at, "Ranking by a phrase");
            int slop = integer(body, "slop", at, 0, 0, TextPhrase.MAX_SLOP);
            return condition(names, "$phrase", object("query", string(words), "slop", Integer.toString(slop)));
        }

        if (multi && (type.equals("bool_prefix") || body.get("prefix") != null || all || body.get("minimum_should_match") != null || type.equals("cross_fields")))
        {
            for (String path : paths.keySet())
                if (!texts.sameQueryAnalyzer(first, texts.indexOf(path)))
                    throw unsupported(at + ".fields", "This multi_match with different analyzers");
        }
        int minimum = 1;
        if (edits != 0 || prefix || body.get("minimum_should_match") != null)
        {
            int wordCount = checkWords(paths, words, prefix, edits, at);
            minimum = minimum(body, wordCount, at);
            if (minimum > wordCount)
                return NONE;
        }
        // These types need all the required words in one field.
        if (most && (all || minimum > 1))
            throw unsupported(at, "Requiring several words with " + type);

        String criteria = minimum > 1 ? null : string(all ? "all" : "any");
        String least = minimum > 1 ? Integer.toString(minimum) : null;
        String fuzzy = fuzzy(null, edits, length);
        String start = prefix ? "true" : null;
        if (rank)
        {
            String[] weights = new String[2 * paths.size()];
            int i = 0;
            for (Map.Entry<String, Float> entry : paths.entrySet())
            {
                weights[i++] = entry.getKey();
                weights[i++] = entry.getValue().toString();
            }
            sort = object("$search", object("query", string(words), "path", multi ? object(weights) : string(names),
                                            "matchCriteria", criteria, "minimumShouldMatch", least, "fuzzy", fuzzy, "prefix", start,
                                            "maxExpansions", expansions, "type", multi ? string(most ? "most_fields" : type) : null, "tie_breaker", tie));
            return ALL;
        }
        String match = object("query", string(words), "matchCriteria", criteria, "minimumShouldMatch", least, "fuzzy", fuzzy, "prefix", start);
        if (multi && type.equals("best_fields") && (all || minimum > 1))
        {
            List<String> any = new ArrayList<>(paths.size());
            for (String path : paths.keySet())
                any.add(condition(path, "$match", match));
            return or(any);
        }
        return condition(names, "$match", match);
    }

    private Map<String, Float> paths(JsonValue fields, String at)
    {
        if (!(fields instanceof ArrayValue) || fields.size() == 0 || fields.size() > TextQuery.MAX_PATHS)
            throw error(at, "Expected an array of 1 to " + TextQuery.MAX_PATHS + " fields");
        Map<String, Float> paths = new LinkedHashMap<>();
        for (int i = 0; i < fields.size(); i++)
        {
            String position = at + '[' + i + ']';
            String name = text(((ArrayValue) fields).element(i), position);
            int caret = name.indexOf('^');
            float weight = 1;
            if (caret >= 0)
            {
                weight = (float) decimal(name.substring(caret + 1), position);
                if (!(weight >= TextQuery.MIN_WEIGHT && weight <= TextQuery.MAX_WEIGHT))
                    throw error(position, "Field weight out of range");
                name = name.substring(0, caret);
            }
            Field field = field(name, position);
            if (field.text < 0 || name.contains("*"))
                throw error(position, "multi_match needs a field in text_paths without a wildcard");
            if (paths.put(field.path, weight) != null)
                throw error(position, "Repeated field");
        }
        return paths;
    }

    private int checkWords(Map<String, Float> paths, String words, boolean prefix, int edits, String at)
    {
        try
        {
            TextQuery query = texts.query(words, paths, new TextQuery.Options(false, 0, 0, false, null));
            int size = 0;
            String last = "";
            for (TextQuery.Word word : query.words())
            {
                if (!word.isAlternative())
                    size++;
                last = word.text();
                // a longer one is looked for without typing errors
                if (edits != 0 && last.codePointCount(0, last.length()) <= StringPattern.MAX_WORD_CHARACTERS)
                {
                    // The index looks for analyzed words with digits only as written.
                    for (int i = 0; i < last.length(); i += Character.charCount(last.codePointAt(i)))
                        if (Character.isDigit(last.codePointAt(i)))
                            throw unsupported(at + ".fuzziness", "fuzziness on a word with digits");
                }
            }
            // The index can leave a single letter out after other words.
            if (prefix && size > 1 && last.codePointCount(0, last.length()) == 1)
                throw unsupported(at, "A single letter as the last prefix after other words");
            return size;
        }
        catch (InvalidTextQueryException e)
        {
            throw error(at, e.getMessage());
        }
    }

    private static int minimum(ObjectValue body, int words, String at)
    {
        String name = "minimum_should_match";
        JsonValue value = body.get(name);
        if (value == null)
            return 1;
        String written = asText(value, at + '.' + name);
        boolean percent = written.endsWith("%");
        try
        {
            int n = Integer.parseInt(percent ? written.substring(0, written.length() - 1) : written);
            if (percent)
            {
                if (n < -100 || n > 100)
                    throw new NumberFormatException();
                return Math.max(1, n < 0 ? words + n * words / 100 : n * words / 100);
            }
            return Math.max(1, n < 0 ? words + n : n);
        }
        catch (NumberFormatException e)
        {
            throw unsupported(at + '.' + name, "This minimum_should_match");
        }
    }

    @Nullable
    private String sort(JsonValue sort)
    {
        List<String> fields = new ArrayList<>();
        for (int i = 0; i < size(sort); i++)
        {
            boolean array = sort instanceof ArrayValue;
            JsonValue item = array ? ((ArrayValue) sort).element(i) : sort;
            String at = array ? "sort[" + i + ']' : "sort";
            if (item.kind() == Kind.STRING)
                sortField(fields, text(item, at), null, at);
            else
            {
                ObjectValue object = asObject(item, at);
                for (int j = 0; j < object.size(); j++)
                    sortField(fields, object.name(j), object.value(j), at + '.' + object.name(j));
            }
        }
        if (sort.kind() == Kind.NULL)
            throw error("sort", "Expected a field, an object or an array");
        return fields.isEmpty() ? null : object(fields.toArray(new String[0]));
    }

    private void sortField(List<String> fields, String name, @Nullable JsonValue direction, String at)
    {
        boolean score = name.equals("_score");
        if (byScore || score && !fields.isEmpty())
            throw unsupported(at, "_score beside another sort field");
        if (Set.of("_doc", "_script", "_geo_distance", "_shard_doc").contains(name))
            throw unsupported(at, name);
        String order = score ? "desc" : "asc";
        String missing = "_last";
        if (direction instanceof ObjectValue)
        {
            ObjectValue options = (ObjectValue) direction;
            keys(options, at, score ? List.of("order") : List.of("order", "missing"));
            order = option(options, "order", at, order);
            missing = option(options, "missing", at, missing);
        }
        else if (direction != null)
            order = text(direction, at).toLowerCase(Locale.ROOT);
        if (!order.equals("asc") && !order.equals("desc"))
            throw error(at, "Expected an order of asc or desc");
        if (score)
        {
            if (order.equals("asc"))
                throw unsupported(at, "Ascending _score");
            byScore = true;
            return;
        }
        if (!missing.equals("_first") && !missing.equals("_last"))
            throw error(at + ".missing", "Expected _first or _last");
        Field field = field(name, at);
        if (field.text >= 0)
            throw error(at, "For a sort on a text field use " + name + KEYWORD);
        if (fields.size() == 2 * SortOrder.MAX_FIELDS)
            throw error(at, "More than " + SortOrder.MAX_FIELDS + " sort fields");
        for (int i = 0; i < fields.size(); i += 2)
            if (fields.get(i).equals(field.path))
                throw error(at, "Repeated sort field");
        fields.add(field.path);
        fields.add(SearchWriter.order(order.equals("desc"), missing.equals("_last")));
    }

    private String knn(ObjectValue body, String at, int depth, Score score)
    {
        if (count)
            throw error(at, "count(*) is not supported with knn");
        if (score == Score.NESTED || score == Score.FILTER || ranked || knn)
            throw unsupported(at, "knn in a filter, nested query or beside another order");
        single(body, at);
        String name = body.name(0);
        at += '.' + name;
        if (name.contains("$"))
            throw error(at, "Field names can't contain $");
        ObjectValue options = asObject(body.value(0), at);
        options(options, at, "vector", "k", "filter", "expand_nested_docs", "ignore_unmapped");
        defaultValue(options, at, "expand_nested_docs", false);
        defaultValue(options, at, "ignore_unmapped", false);
        int k = integer(options, "k", at, 0, 1, 10_000);
        // facets would count all documents of the filter, and not the k nearest
        if (limit == DataLimits.NO_LIMIT)
            throw error(at, "knn needs a LIMIT in CQL, and can't be used with FACET");
        if (k < limit)
            throw error(at + ".k", "knn needs a k that isn't smaller than the LIMIT in CQL");

        ColumnMetadata column;
        try
        {
            column = vectorColumn.get();
        }
        catch (InvalidRequestException e)
        {
            throw error(at, "knn needs one vector column. Set vector_column on the index if the table has several");
        }
        if (!name.equals(column.name.toString()))
            throw error(at, "knn needs the vector column " + column.name);
        JsonValue vector = options.get("vector");
        int dimension = ((VectorType<?>) column.type).dimension;
        if (!(vector instanceof ArrayValue) || vector.size() != dimension)
            throw error(at + ".vector", "Expected " + dimension + " numbers");
        for (int i = 0; i < dimension; i++)
        {
            String place = at + ".vector[" + i + ']';
            if (!Float.isFinite((float) finite(((ArrayValue) vector).element(i), place)))
                throw error(place, "Not a finite float");
        }
        sort = object("$vector", value(vector));
        String filter = options.get("filter") == null ? ALL : clause(options.get("filter"), at + ".filter", depth + 1, Score.FILTER);
        knn = true;
        return filter;
    }

    private String geo(String kind, ObjectValue body, String at)
    {
        boolean distance = kind.equals("geo_distance");
        boolean box = kind.equals("geo_bounding_box");
        String name = fieldName(body, at, "distance", "unit", "distance_type", "validation_method", "ignore_unmapped", "type");
        if (distance)
        {
            options(body, at, name, "distance", "unit", "distance_type", "validation_method", "ignore_unmapped");
            defaultValue(body, at, "distance_type", "arc");
        }
        else if (box)
        {
            options(body, at, name, "type", "validation_method", "ignore_unmapped");
            defaultValue(body, at, "type", "memory");
        }
        else
            options(body, at, name, "validation_method", "ignore_unmapped");
        defaultValue(body, at, "validation_method", "STRICT");
        defaultValue(body, at, "ignore_unmapped", false);
        String position = at + '.' + name;
        String path = field(name, position).path;
        JsonValue shape = body.get(name);
        String area;
        if (distance)
        {
            double meters = distance(body, at);
            area = object("circle", object("center", point(point(shape, position)), "radius", Double.toString(meters)));
        }
        else if (box)
            area = object("box", box(asObject(shape, position), position));
        else
        {
            ObjectValue polygon = asObject(shape, position);
            keys(polygon, position, List.of("points"));
            JsonValue points = polygon.get("points");
            position += ".points";
            if (!(points instanceof ArrayValue) || points.size() < 3)
                throw error(position, "Expected at least three points");
            List<String> ring = new ArrayList<>(points.size() + 1);
            for (int i = 0; i < points.size(); i++)
            {
                double[] pair = point(((ArrayValue) points).element(i), position + '[' + i + ']');
                ring.add(list(List.of(Double.toString(pair[0]), Double.toString(pair[1]))));
            }
            if (!ring.get(0).equals(ring.get(ring.size() - 1)))
                ring.add(ring.get(0));
            area = object("polygon", object("type", string("Polygon"), "coordinates", list(List.of(list(ring)))));
        }
        return condition(path, "$geoWithin", area);
    }

    private static String box(ObjectValue box, String at)
    {
        double[] sw;
        double[] ne;
        if (box.get("top_left") != null || box.get("bottom_right") != null)
        {
            keys(box, at, List.of("top_left", "bottom_right"));
            double[] nw = point(box.get("top_left"), at + ".top_left");
            double[] se = point(box.get("bottom_right"), at + ".bottom_right");
            sw = new double[]{ nw[0], se[1] };
            ne = new double[]{ se[0], nw[1] };
        }
        else if (box.get("top_right") != null || box.get("bottom_left") != null)
        {
            keys(box, at, List.of("top_right", "bottom_left"));
            sw = point(box.get("bottom_left"), at + ".bottom_left");
            ne = point(box.get("top_right"), at + ".top_right");
        }
        else
        {
            keys(box, at, List.of("left", "right", "bottom", "top"));
            sw = new double[]{ finite(box.get("left"), at + ".left"), finite(box.get("bottom"), at + ".bottom") };
            ne = new double[]{ finite(box.get("right"), at + ".right"), finite(box.get("top"), at + ".top") };
        }
        if (sw[1] >= ne[1] || sw[0] == ne[0] || Math.abs(sw[0]) > 180 || Math.abs(ne[0]) > 180 || sw[1] < -90 || ne[1] > 90)
            throw error(at, "Invalid bounding box");
        return object("southwest", point(sw), "northeast", point(ne));
    }

    private static String point(double[] pair)
    {
        return object("lon", Double.toString(pair[0]), "lat", Double.toString(pair[1]));
    }

    private static double[] point(JsonValue point, String at)
    {
        double lon;
        double lat;
        if (point instanceof ArrayValue && point.size() == 2)
        {
            lon = finite(((ArrayValue) point).element(0), at + "[0]");
            lat = finite(((ArrayValue) point).element(1), at + "[1]");
        }
        else if (point instanceof ObjectValue)
        {
            ObjectValue object = (ObjectValue) point;
            keys(object, at, List.of("lat", "lon"));
            lon = finite(object.get("lon"), at + ".lon");
            lat = finite(object.get("lat"), at + ".lat");
        }
        else
        {
            String[] pair = text(point, at).split(",", -1);
            if (pair.length != 2)
                throw error(at, "Expected a point with lat and lon");
            lat = decimal(pair[0].trim(), at);
            lon = decimal(pair[1].trim(), at);
        }
        if (Math.abs(lon) > 180 || Math.abs(lat) > 90)
            throw error(at, "Point outside the earth");
        return new double[]{ lon, lat };
    }

    private static double distance(ObjectValue body, String at)
    {
        String unit = body.get("unit") == null ? "m" : text(body.get("unit"), at + ".unit");
        double scale = meters(unit, at + ".unit");
        String position = at + ".distance";
        Matcher matcher = DISTANCE.matcher(asText(body.get("distance"), position).trim());
        if (!matcher.matches())
            throw error(position, "Expected a distance with an optional unit");
        if (!matcher.group(2).isEmpty())
            scale = meters(matcher.group(2), position);
        double distance = decimal(matcher.group(1), position) * scale;
        if (!Double.isFinite(distance) || distance <= 0)
            throw error(position, "Expected a positive distance");
        return distance;
    }

    private static double meters(String unit, String at)
    {
        switch (unit)
        {
            case "m":
            case "meters":
                return 1;
            case "km":
            case "kilometers":
                return 1000;
            case "mi":
            case "miles":
                return 1609.344;
            case "yd":
            case "yards":
                return 0.9144;
            case "ft":
            case "feet":
                return 0.3048;
            case "in":
            case "inch":
                return 0.0254;
            case "cm":
            case "centimeters":
                return 0.01;
            case "mm":
            case "millimeters":
                return 0.001;
            case "nmi":
            case "NM":
            case "nauticalmiles":
                return 1852;
            default:
                throw unsupported(at, "This distance unit");
        }
    }

    private static ObjectValue longForm(JsonValue operand, String key)
    {
        return operand instanceof ObjectValue ? (ObjectValue) operand : ObjectValue.of(Map.of(key, operand));
    }

    private static ObjectValue single(JsonValue value, String at)
    {
        ObjectValue object = asObject(value, at);
        if (object.size() != 1)
            throw error(object.size() < 2 ? at : at + '.' + object.name(1), "Expected exactly one field");
        return object;
    }

    private static ObjectValue asObject(JsonValue value, String at)
    {
        if (!(value instanceof ObjectValue))
            throw error(at, "Expected an object");
        return (ObjectValue) value;
    }

    private static String fieldName(ObjectValue body, String at, String... parameters)
    {
        List<String> names = Arrays.asList(parameters);
        String field = null;
        for (int i = 0; i < body.size(); i++)
        {
            String name = body.name(i);
            if (name.equals("_name") || name.equals("boost") || names.contains(name))
                continue;
            if (field != null)
                throw error(at + '.' + name, "Expected one field, found " + field + " and " + name);
            field = name;
        }
        if (field == null)
            throw error(at, "Missing field");
        return field;
    }

    private static void options(ObjectValue body, String at, String... options)
    {
        List<String> names = new ArrayList<>(Arrays.asList(options));
        names.add("_name");
        names.add("boost");
        keys(body, at, names);
        defaultValue(body, at, "boost", 1);
        if (body.get("_name") != null)
            text(body.get("_name"), at + "._name");
    }

    private static void keys(ObjectValue body, String at, List<String> names)
    {
        for (int i = 0; i < body.size(); i++)
        {
            if (!names.contains(body.name(i)))
                throw unsupported(at + '.' + body.name(i), body.name(i));
        }
    }

    private static void defaultValue(ObjectValue body, String at, String name, Object expected)
    {
        JsonValue value = body.get(name);
        if (value == null)
            return;
        String position = at + '.' + name;
        boolean matches = expected instanceof Boolean ? bool(value, position) == (Boolean) expected
                        : expected instanceof Integer ? number(value, position).doubleValue() == (Integer) expected
                        : expected.toString().equalsIgnoreCase(text(value, position));
        if (!matches)
            throw error(position, "Only " + name + " of " + expected + " is supported");
    }

    private static boolean bool(JsonValue value, String at)
    {
        if (!(value instanceof BooleanValue))
            throw error(at, "Expected a boolean");
        return ((BooleanValue) value).value();
    }

    private static String option(ObjectValue body, String key, String at, String fallback)
    {
        return body.get(key) == null ? fallback : text(body.get(key), at + '.' + key).toLowerCase(Locale.ROOT);
    }

    private static String text(JsonValue value, String at)
    {
        if (value == null || value.kind() != Kind.STRING)
            throw error(at, "Expected a string");
        return ((TextValue) value).text();
    }

    private static String asText(JsonValue value, String at)
    {
        if (value != null && (value.kind() == Kind.BOOLEAN || value.kind() == Kind.NUMBER))
            return scalar(value, at);
        return text(value, at);
    }

    private static String scalar(JsonValue value, String at)
    {
        if (value == null || value.isContainer() || value.kind() == Kind.NULL || value.kind() == Kind.BINARY)
            throw error(at, "Expected a non-null scalar value");
        if (value.kind() == Kind.NUMBER)
            number(value, at);
        return value(value);
    }

    private static Number number(JsonValue value, String at)
    {
        if (!(value instanceof NumberValue))
            throw error(at, "Expected a number");
        NumberValue number = (NumberValue) value;
        Number canonical = number.canonical();
        if (canonical == null)
            throw error(at, "Number out of range");
        try
        {
            if (new BigDecimal(number.text()).compareTo(new BigDecimal(canonical.toString())) != 0)
                throw error(at, "More digits than a double can hold. Store such numbers as text");
        }
        catch (NumberFormatException e)
        {
            throw error(at, "Number out of range");
        }
        return canonical;
    }

    /** One that isn't compared with values of documents, so with any number of digits. */
    private static double finite(JsonValue value, String at)
    {
        if (!(value instanceof NumberValue))
            throw error(at, "Expected a number");
        return decimal(((NumberValue) value).text(), at);
    }

    private static int integer(ObjectValue body, String name, String at, int fallback, int min, int max)
    {
        JsonValue value = body.get(name);
        if (value == null)
            return fallback;
        String position = at + '.' + name;
        try
        {
            int n = Integer.parseInt(asText(value, position));
            if (n >= min && n <= max)
                return n;
        }
        catch (NumberFormatException e)
        {
            throw error(position, "Expected an integer for " + name);
        }
        throw error(position, "Expected " + name + " from " + min + " to " + max);
    }

    private static double decimal(String text, String at)
    {
        try
        {
            double value = new BigDecimal(text).doubleValue();
            if (Double.isFinite(value))
                return value;
        }
        catch (NumberFormatException e)
        {
            throw error(at, "Expected a number");
        }
        throw error(at, "Expected a finite number");
    }

    private static InvalidRequestException unsupported(String at, String feature)
    {
        return error(at, feature + " is not supported yet");
    }

    private static InvalidRequestException error(String at, String message)
    {
        return new InvalidRequestException(message + " at " + at);
    }
}
