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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Two small tables with searches and their expected answers and scores.
 */
public final class SearchExamples
{
    public static final class Example
    {
        public final String name;
        public final String expression;
        public final List<String> ids;
        /** Of the first rows, to four decimals, or none for an order that isn't ranked. */
        public final List<Double> scores;

        private Example(String name, String expression, List<String> ids, List<Double> scores)
        {
            this.name = name;
            this.expression = expression;
            this.ids = ids;
            this.scores = scores;
        }
    }

    /**
     * The documents by id, and what is searched in them.
     */
    public static final class Table
    {
        public final String options;
        public final Map<String, String> rows;
        public final List<Example> examples;

        private Table(String options, Map<String, String> rows, List<Example> examples)
        {
            this.options = options;
            this.rows = rows;
            this.examples = examples;
        }
    }

    public static final String CHUNKS_OPTIONS = "{'text_paths': 'text', 'index_analyzer': 'english'}";
    public static final Map<String, String> CHUNKS = new LinkedHashMap<>();

    static
    {
        CHUNKS.put("C1", chunk("acme", "hr-17", "Parental leave is 16 weeks. Use form HR-204.", "\"staff\"", "2026-03-01"));
        CHUNKS.put("C2", chunk("acme", "hr-17", "Unpaid leave needs the approval of a manager.", "\"staff\"", "2026-03-01"));
        CHUNKS.put("C3", chunk("acme", "fin-3", "Travel costs are paid back within 30 days.", "\"finance\"", "2026-06-01"));
        CHUNKS.put("C4", chunk("beta", "hr-1", "Parental leave is 20 weeks.", "\"staff\"", "2026-01-01"));
        CHUNKS.put("C5", chunk("acme", "it-9", "Error ERR-01555: snapshot too old. Raise retention_period.", "\"it\", \"staff\"", "2025-02-01"));
    }

    public static final List<Example> OF_CHUNKS = List.of(
        ranked("parental leave weeks", "{\"tenant\": \"acme\"}", "{\"text\": \"parental leave weeks\"}", List.of("C1", "C2"), 0.9443, 0.2691),
        new Example("ERR-01555", "{\"filter\": {\"text\": {\"$match\": \"ERR-01555\"}}}", List.of("C5"), Collections.emptyList()),
        ranked("other readers", "{\"tenant\": \"acme\", \"acl\": {\"$in\": [\"staff\", \"hr\"]}}", "{\"text\": \"travel costs\"}", List.of()),
        ranked("many groups", "{\"tenant\": \"acme\", \"acl\": {\"$in\": [" + groups(500) + ", \"staff\"]}}", "{\"text\": \"parental leave weeks\"}",
               List.of("C1", "C2"), 0.9443, 0.2691),
        ranked("many groups of others", "{\"tenant\": \"acme\", \"acl\": {\"$in\": [" + groups(1000) + "]}}", "{\"text\": \"parental leave weeks\"}",
               List.of()),
        ranked("how long", "{\"tenant\": \"acme\", \"created\": {\"$gte\": \"2026-01-01\"}}", "{\"text\": \"how long is parental leave\"}", List.of("C1", "C2"), 0.5833, 0.2691));

    public static final String PRODUCTS_OPTIONS = "{'text_paths': 'title, brand, description', 'index_analyzer': 'english'}";
    public static final Map<String, String> PRODUCTS = new LinkedHashMap<>();

    static
    {
        PRODUCTS.put("P1", product("MX-4410-B", "Velo Air running shoes", "Velo", "Light red shoe for the road", "shoes", 89.9, 12));
        PRODUCTS.put("P2", product("MX-4410-R", "Red leather shoes", "Acme", "Classic", "shoes", 120, 0));
        PRODUCTS.put("P3", product("ZK-17", "Shoe polish, red", "Lustre", "Care for leather", "care", 6.5, 300));
        PRODUCTS.put("P4", product("AB_100%", "Running socks", "Velo", "Two pairs", "socks", 9, 50));
    }

    private static final String PATHS = "\"type\": \"cross_fields\", \"path\": {\"title\": 3, \"brand\": 2, \"description\": 1}";

    public static final List<Example> OF_PRODUCTS = List.of(
        ranked("red shoes", "{\"stock\": {\"$gt\": 0}}", "{\"$search\": {\"query\": \"red shoes\", " + PATHS + "}}", List.of("P3", "P1"), 1.4316, 0.6670),
        ranked("the counts of each path", "{\"stock\": {\"$gt\": 0}}", "{\"$search\": {\"query\": \"red shoes\", " + PATHS.replace("cross_fields", "best_fields_per_word") + "}}", List.of("P3", "P1"), 1.4316, 0.8432),
        ranked("red shoes, shoes", "{\"stock\": {\"$gt\": 0}, \"category\": \"shoes\"}", "{\"$search\": {\"query\": \"red shoes\", " + PATHS + "}}", List.of("P1"), 0.6670),
        ranked("velo running", null, "{\"$search\": {\"query\": \"velo running\", \"matchCriteria\": \"all\", " + PATHS + "}}", List.of("P4", "P1"), 1.7246, 1.6636),
        ranked("typing errors", null, "{\"$search\": {\"query\": \"vleo runing shoos\", \"fuzzy\": {}, " + PATHS + "}}", inOrderOfTokens(List.of("P1", "P4"), "P2", "P3"),
               1.4994, 1.2022, 0.3648, 0.3648),
        ranked("while typing", null, "{\"$search\": {\"query\": \"running sho\", \"prefix\": true, \"matchCriteria\": \"all\", " + PATHS + "}}", List.of("P1"), 1.1528),
        ranked("one letter of the next word", null, "{\"$search\": {\"query\": \"running s\", \"prefix\": true, \"matchCriteria\": \"all\", \"path\": {\"title\": 3}}}",
               List.of("P4", "P1"), 1.0944, 0.8318),
        new Example("shoes by price", "{\"filter\": {\"title\": {\"$match\": \"shoe\"}, \"category\": \"shoes\", \"price\": {\"$lte\": 100}}, \"sort\": {\"price\": 1}}",
                    List.of("P1"), Collections.emptyList()),
        ranked("no such word", null, "{\"title\": \"tablet\"}", List.of()));

    /** With what somebody has typed so far; "runn" isn't the start of any word that the analyzer {@code english} gives. */
    private static final List<Example> WHILE_TYPING = List.of(
        typing("running sho", List.of("P1"), 1.3308),
        typing("runn", List.of("P4", "P1"), 0.6254, 0.4753),
        typing("running s", List.of("P4", "P1"), 1.0944, 0.8318),
        new Example("a path with a field for typing and one without", "{\"sort\": {\"$search\": {\"query\": \"red acm\", \"prefix\": true, \"matchCriteria\": \"all\", " +
                                                                      "\"path\": [\"title\", \"brand\"]}}}", List.of("P2"), Collections.emptyList()),
        new Example("a filter while typing", "{\"filter\": {\"title, brand\": {\"$match\": {\"query\": \"velo runn\", \"prefix\": true}}}, \"sort\": {\"price\": 1}}",
                    List.of("P4", "P1"), Collections.emptyList()),
        OF_PRODUCTS.get(0));

    private static final Map<String, String> PRODUCTS_WITH_A_MISSPELLING = new LinkedHashMap<>(PRODUCTS);
    private static final Map<String, String> SHIRTS = new LinkedHashMap<>();
    private static final Map<String, String> HEADPHONES = new LinkedHashMap<>();

    static
    {
        PRODUCTS_WITH_A_MISSPELLING.put("P5", product("WS-1", "Wool socks", "Acme", "Looks like Vleo", "socks", 5, 1));

        String[] titles = { "Red cotton shirt long sleeves slim fit men", "Red skirt", "Blue jeans regular fit", "Green hat", "Wool coat for winter days" };
        for (int i = 0; i < titles.length; i++)
            SHIRTS.put("t" + i, "{\"title\": \"" + titles[i] + "\"}");

        HEADPHONES.put("kora", "{\"title\": \"Kora headphones\"}");
        for (int i = 0; i < 5; i++)
            HEADPHONES.put("taro" + i, "{\"title\": \"Taro headphones\"}");
        for (int i = 0; i < 30; i++)
            HEADPHONES.put("plate" + i, "{\"title\": \"Kola plate\"}");
    }

    private static final String TITLES_OPTIONS = "{'text_paths': 'title', 'index_analyzer': 'english'}";

    public static final List<Table> TABLES = List.of(
        new Table(CHUNKS_OPTIONS, CHUNKS, OF_CHUNKS),
        new Table(PRODUCTS_OPTIONS, PRODUCTS, OF_PRODUCTS),
        new Table(PRODUCTS_OPTIONS.replace("}", ", 'typing_paths': 'title'}"), PRODUCTS, WHILE_TYPING),
        new Table(PRODUCTS_OPTIONS, PRODUCTS_WITH_A_MISSPELLING, List.of(
            ranked("a misspelling that is somewhere", null, "{\"$search\": {\"query\": \"vleo runing shoos\", \"fuzzy\": {}, " + PATHS + "}}",
                   inOrderOfTokens(List.of("P1", "P4", "P5"), "P2", "P3"), 1.3366, 1.0504, 0.5717, 0.5356, 0.5356))),
        new Table(TITLES_OPTIONS, SHIRTS, List.of(
            ranked("the word before a near one", null, "{\"$search\": {\"query\": \"red shirt\", \"fuzzy\": {}, \"path\": \"title\"}}", List.of("t0", "t1"), 0.7296, 0.6587),
            ranked("without near words", null, "{\"title\": \"red shirt\"}", List.of("t0", "t1"), 0.7296, 0.5003))),
        new Table(TITLES_OPTIONS, HEADPHONES, List.of(
            ranked("a rare word before a frequent near one", null, "{\"$search\": {\"query\": \"kora headphones\", \"fuzzy\": {}, \"path\": \"title\"}}",
                   kora(), 2.2475, 0.7905, 0.7905, 0.7905, 0.7905, 0.7905, 0.0659))));

    private SearchExamples()
    {
    }

    private static String groups(int count)
    {
        return IntStream.range(0, count).mapToObj(i -> "\"group-" + i + '"').collect(Collectors.joining(", "));
    }

    private static List<String> kora()
    {
        return inOrderOfTokens(inOrderOfTokens(List.of("kora"), HEADPHONES.keySet().stream().filter(id -> id.startsWith("taro")).toArray(String[]::new)),
                               HEADPHONES.keySet().stream().filter(id -> id.startsWith("plate")).toArray(String[]::new));
    }

    private static List<String> inOrderOfTokens(List<String> first, String... others)
    {
        List<JsonTableModel.Row> rows = new ArrayList<>();
        for (String id : others)
            rows.add(new JsonTableModel.Row(id, "{}", null));
        List<String> ids = new ArrayList<>(first);
        JsonTableModel.select(rows, new JsonTableModel.Query(null, null, 0)).forEach(row -> ids.add(row.id));
        return ids;
    }

    private static Example ranked(String name, String filter, String sort, List<String> ids, Double... scores)
    {
        return new Example(name, '{' + (filter == null ? "" : "\"filter\": " + filter + ", ") + "\"sort\": " + sort + '}', ids, List.of(scores));
    }

    private static Example typing(String text, List<String> ids, Double... scores)
    {
        return ranked(text, null, "{\"$search\": {\"query\": \"" + text + "\", \"prefix\": true, \"matchCriteria\": \"all\", \"path\": {\"title\": 3}}}", ids, scores);
    }

    private static String chunk(String tenant, String docId, String text, String acl, String created)
    {
        return String.format("{\"tenant\": \"%s\", \"docId\": \"%s\", \"lang\": \"en\", \"text\": \"%s\", \"acl\": [%s], \"created\": \"%s\"}",
                             tenant, docId, text, acl, created);
    }

    private static String product(String sku, String title, String brand, String description, String category, double price, int stock)
    {
        return String.format("{\"sku\": \"%s\", \"title\": \"%s\", \"brand\": \"%s\", \"description\": \"%s\", \"category\": \"%s\", \"price\": %s, \"stock\": %d}",
                             sku, title, brand, description, category, price, stock);
    }
}
