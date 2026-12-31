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

package org.apache.cassandra.index.json;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.TextModel.Condition;
import org.apache.cassandra.index.json.TextModel.Phrase;
import org.apache.cassandra.index.json.TextModel.Search;
import org.apache.cassandra.index.json.query.SortOrder;

/**
 * Random writes of documents with texts, and random searches in them. The words are few and some differ by one or two
 * edits, so that they are repeated in a text and many texts have the same score.
 */
public final class RandomTextTable
{
    public static final List<String> TEXT_PATHS = List.of("title", "description", "maker.name");
    public static final String INDEX_OPTIONS = "{'text_paths': '" + String.join(", ", TEXT_PATHS) + "'}";

    /** Among them letters and ideographs outside of the basic plane. */
    private static final String[] WORDS = { "red", "Red", "rad", "reed", "shoe", "shoes", "Schuhe", "running", "runing", "Velo", "vleo", "4410", "4411",
                                            "a", "ab", "MX", "\uD801\uDC00\uD801\uDC01", "\uD801\uDC28", "\u6F22", "\uD840\uDC00" };
    /** Longer than what an index has of a string. */
    private static final String LONG_START = String.join("", Collections.nCopies(30, "long "));
    private static final String[] PATTERNS = { "%44%", "44-%", "%-33", "_%-0", "%4%3%", "long%-44", "%-2%", "%none%" };
    private static final String[] SEPARATORS = { " ", " ", " ", ", ", "-" };

    /**
     * A filter that can have words in it, and the order of a path, of a search, or of the tokens.
     */
    public static final class Query
    {
        @Nullable
        private final String filter;
        private final List<Condition> conditions;
        private final boolean isNegated;
        /** Whether one condition is enough. */
        private final boolean isAny;
        @Nullable
        public final SortOrder sort;
        @Nullable
        public final Search search;
        public final int limit;

        private Query(@Nullable String filter, List<Condition> conditions, boolean isNegated, boolean isAny, @Nullable SortOrder sort, @Nullable Search search, int limit)
        {
            this.filter = filter;
            this.conditions = conditions;
            this.isNegated = isNegated;
            this.isAny = isAny;
            this.sort = sort;
            this.search = search;
            this.limit = limit;
        }

        public String expression()
        {
            List<String> members = new ArrayList<>();
            List<String> filters = new ArrayList<>();
            if (filter != null)
                filters.add(filter);
            for (Condition condition : conditions)
                filters.add(isNegated ? "{\"$not\": " + condition.match() + '}' : condition.match());
            if (filters.size() > 1)
                members.add("\"filter\": {\"" + (isAny ? "$or" : "$and") + "\": [" + String.join(", ", filters) + "]}");
            else if (!filters.isEmpty())
                members.add("\"filter\": " + filters.get(0));
            if (search != null)
                members.add("\"sort\": " + search.sort());
            if (sort != null)
                members.add("\"sort\": {\"" + sort.path() + "\": " + (sort.isDescending() ? -1 : 1) + '}');
            return '{' + String.join(", ", members) + '}';
        }

        /** @return the statement, {@code %s} standing for the table */
        public String cql(String index)
        {
            return "SELECT id, doc, note FROM %s WHERE expr(" + index + ", '" + expression().replace("%", "%%") + "')" + (limit == 0 ? "" : " LIMIT " + limit);
        }

        /**
         * @return whether the best words come before the others. In the few rows of a filter all count
         */
        public boolean isInParts()
        {
            if (isNegated && isAny && conditions.stream().anyMatch(Condition::isEmpty))
                return true;
            return filter == null && (conditions.isEmpty() || isNegated && conditions.stream().allMatch(Condition::isEmpty));
        }

        /**
         * @return the rows that satisfy the filter
         */
        public List<Row> filter(Collection<Row> rows)
        {
            return rows.stream().filter(this::accepts).collect(Collectors.toList());
        }

        private boolean accepts(Row row)
        {
            if (row.doc == null)
                return false;
            if (isInParts())
                return true;
            if (filter != null)
            {
                JsonTableModel.Query plain = new JsonTableModel.Query(filter, null, 0);
                boolean isAccepted = !JsonTableModel.select(Collections.singletonList(row), plain).isEmpty();
                if (isAccepted == isAny)
                    return isAny;
            }
            for (Condition condition : conditions)
            {
                boolean matches = condition.matches(row) != isNegated;
                if (matches == isAny)
                    return isAny;
            }
            return !isAny;
        }

        /**
         * @return the answer of a query that isn't ranked
         */
        public List<Row> select(Collection<Row> rows)
        {
            return JsonTableModel.select(filter(rows), new JsonTableModel.Query(null, sort, limit));
        }

        @Override
        public String toString()
        {
            return expression() + (limit == 0 ? "" : " LIMIT " + limit);
        }
    }

    private static final String[] MINIMUMS = { "2", "2", "3", "3", "60%", "75%", "100", "1" };

    private final Random random;
    private final int keys;
    /** Phrases taken from a recent write have a chance to match even with four words. */
    private String recentText = "red running shoes red";
    private long lastTimestamp = 1_000_000;
    /** The model needs a timestamp of its own for each write. */
    private final Set<Long> lateTimestamps = new HashSet<>();

    public RandomTextTable(Random random, int keys)
    {
        this.random = random;
        this.keys = keys;
    }

    public Write write()
    {
        String id = "k" + random.nextInt(keys);
        lastTimestamp += 10;
        long timestamp = lastTimestamp;
        if (random.nextInt(10) == 0)
        {
            do
            {
                timestamp = lastTimestamp - random.nextInt(300);
            }
            while (timestamp % 10 == 0 || !lateTimestamps.add(timestamp));
        }
        int kind = random.nextInt(100);
        if (kind < 50)
            return Write.insert(id, document(), random.nextInt(4) == 0 ? "x" : null, timestamp);
        if (kind < 80)
            return Write.updateDoc(id, document(), timestamp);
        if (kind < 88)
            return Write.updateNote(id, "n" + random.nextInt(5), timestamp);
        return kind < 95 ? Write.deleteRow(id, timestamp) : Write.deleteDoc(id, timestamp);
    }

    private String document()
    {
        List<String> members = new ArrayList<>();
        members.add("\"price\": " + random.nextInt(5));
        if (random.nextInt(4) > 0)
            members.add("\"sku\": " + (random.nextInt(5) == 0 ? "[" + sku() + ", 7, " + sku() + ']' : sku()));
        if (random.nextInt(10) > 0)
            members.add("\"title\": " + value(4));
        if (random.nextInt(3) > 0)
            members.add("\"description\": " + value(random.nextInt(5) == 0 ? 90 : 12));
        if (random.nextInt(2) == 0)
        {
            int shape = random.nextInt(6);
            if (shape == 0)
                members.add("\"maker\": " + value(2));
            else if (shape == 1)
                members.add("\"maker\": [{\"name\": " + value(2) + "}, null, \"red\", [{\"name\": \"red\"}], {\"name\": " + value(2) + "}]");
            else
                members.add("\"maker\": {\"name\": " + value(2) + ", \"title\": \"red\"}");
        }
        return '{' + String.join(", ", members) + '}';
    }

    private String sku()
    {
        return "\"" + (random.nextInt(6) == 0 ? LONG_START : "") + random.nextInt(5) * 11 + '-' + random.nextInt(5) * 11 + "\"";
    }

    /**
     * One of each kind of condition that an index can have a way of its own for.
     */
    private String filter()
    {
        String pattern = PATTERNS[random.nextInt(PATTERNS.length)];
        String ofSku = "{\"sku\": " + (random.nextInt(3) == 0 ? "{\"$regexp\": \"" + pattern.replace("%", ".*").replace('_', '.') : "{\"$like\": \"" + pattern) + "\"}}";
        String comparison = "{\"price\": {\"$" + (random.nextBoolean() ? "lte" : "gt") + "\": " + random.nextInt(5) + "}}";
        switch (random.nextInt(12))
        {
            case 0:
                return ofSku;
            case 1:
                return "{\"$not\": " + ofSku + '}';
            case 2:
                return "{\"sku\": {\"$fuzzy\": {\"value\": \"44-32\", \"prefixLength\": 0}}}";
            case 3:
                return "{\"$or\": [" + comparison + ", " + ofSku + "]}";
            case 4:
                return "{\"price\": {\"$" + (random.nextBoolean() ? "in" : "nin") + "\": [1, 3]}}";
            case 5:
                return "{\"price\": " + (random.nextBoolean() ? "2" : "{\"$ne\": 2}") + '}';
            case 6:
                return "{\"maker\": {\"$exists\": " + random.nextBoolean() + "}}";
            case 7:
                return "{\"sku\": " + (random.nextBoolean() ? "{\"$size\": 3}" : "{\"$all\": [7]}") + '}';
            default:
                return comparison;
        }
    }

    private String value(int maxWords)
    {
        switch (random.nextInt(12))
        {
            case 0:
                return random.nextBoolean() ? "null" : "4410";
            case 1:
                return "\"\"";
            case 2:
                return "[" + text(maxWords) + ", 7, [\"red\"], {\"name\": \"red\"}, " + text(maxWords) + ']';
            default:
                return text(maxWords);
        }
    }

    private String text(int maxWords)
    {
        StringBuilder text = new StringBuilder("\"");
        int length = random.nextInt(maxWords + 1);
        for (int i = 0; i < length; i++)
            text.append(WORDS[random.nextInt(WORDS.length)]).append(SEPARATORS[random.nextInt(SEPARATORS.length)]);
        if (length >= 4)
            recentText = text.toString();
        return text.append('"').toString();
    }

    private Phrase phrase()
    {
        List<String> words = TextModel.words(recentText);
        int length = 2 + random.nextInt(3);
        int start = random.nextInt(words.size() - length + 1);
        List<String> terms = words.subList(start, start + length);
        if (random.nextBoolean())
            Collections.shuffle(terms, random);
        List<String> paths = new ArrayList<>(TEXT_PATHS);
        Collections.shuffle(paths, random);
        return new Phrase(paths.subList(0, 1 + random.nextInt(paths.size())), terms, random.nextInt(4));
    }

    private Search search(boolean isRanked)
    {
        List<String> words = new ArrayList<>();
        for (int i = random.nextInt(20) == 0 ? 0 : 1 + random.nextInt(isRanked ? 4 : 2); i > 0; i--)
            words.add(random.nextInt(15) == 0 ? "missing" : WORDS[random.nextInt(WORDS.length)]);
        List<String> paths = new ArrayList<>(TEXT_PATHS);
        Collections.shuffle(paths, random);
        Map<String, Double> weights = new LinkedHashMap<>();
        for (String path : paths.subList(0, 1 + random.nextInt(paths.size())))
            weights.put(path, isRanked ? (1 + random.nextInt(8)) / 2.0 : 1);
        int maxEdits = random.nextInt(3) == 0 ? 1 + random.nextInt(2) : 0;
        boolean hasPrefix = random.nextInt(4) == 0;
        boolean isAll = random.nextInt(3) == 0 || !isRanked;
        int prefixLength = random.nextInt(3);
        int maxExpansions = isRanked && (maxEdits > 0 || hasPrefix) ? random.nextInt(4) : 0;
        // the random numbers after this one don't depend on the way that the paths are put together
        int way = isRanked ? (weights.toString().hashCode() >>> 3) % 8 : 0;
        String type = way == 1 || way == 2 ? "cross_fields" : way == 3 ? "most_fields" : way >= 6 ? "best_fields" : "best_fields_per_word";
        int least = (words.hashCode() >>> 2) % 16;
        return new Search(String.join(" ", words), weights, isAll, maxEdits, prefixLength, hasPrefix, maxExpansions, type, way == 2 || way == 4 || way == 7 ? 0.3 : way == 5 ? 1 : 0)
               .withMinimum(least >= MINIMUMS.length ? null : MINIMUMS[least]);
    }

    /**
     * @return a ranked search for words that are nearly always too many, in the rows of a filter
     */
    public Query fewRows()
    {
        Search search = search(true);
        boolean hasPrefix = random.nextBoolean();
        search = new Search(search.text, search.paths, search.isAll, hasPrefix ? 0 : 2, 0, hasPrefix, 1, search.type, search.tieBreaker).withMinimumOf(search);
        return new Query("{\"price\": {\"$gt\": " + random.nextInt(3) + "}}", List.of(), false, false, null, search, 60);
    }

    public static Query oneCompletion()
    {
        return new Query(null, List.of(), false, false, null, new Search("sho", Map.of("title", 1.0), false, 0, 0, true, 1), 60);
    }

    public Query query()
    {
        String filter = random.nextBoolean() ? null : filter();
        int order = random.nextInt(8);
        List<Condition> conditions = new ArrayList<>();
        if (random.nextInt(4) == 0)
            conditions.add(phrase());
        if (random.nextInt(3) == 0 || order > 5 && conditions.isEmpty())
            conditions.add(search(false));
        return new Query(filter, conditions, !conditions.isEmpty() && random.nextBoolean(), random.nextInt(3) == 0,
                         order == 6 ? new SortOrder("price", random.nextBoolean()) : null,
                         order < 6 ? search(true) : null,
                         order < 6 ? 1 + random.nextInt(60) : 0);
    }
}
