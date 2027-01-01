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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.FilteredKeys;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.ReferenceExample;
import org.apache.cassandra.index.json.SortedEntries;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.matcher.MatchedDocument;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.Operator;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextDocument;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every kind of filter with every way to search, compared with what the filter says of each document. The kinds are those
 * of the enumerations, so that a new one, or a new way, fails here until it is added.
 */
@RunWith(Parameterized.class)
public class JsonIndexFilterTest extends JsonCQLTester
{
    private static final String ALL_PATHS = "{'text_paths': 'title, all, b.*', 'sources.all': 'title, sku, price, b.*', 'pattern_paths': 'sku'}";

    @Parameterized.Parameter
    public String options;
    /** The rows that are read before the index is asked for the conditions, or -1. */
    @Parameterized.Parameter(1)
    public long readsWithoutIndex;

    @Parameterized.Parameter(2)
    public boolean mapped;

    private int maxRowsCounted;
    private WithProperties properties;

    @Parameterized.Parameters(name = "{0}, {1}, mapped={2}")
    public static List<Object[]> options()
    {
        String config = CassandraRelevantProperties.CASSANDRA_CONFIG.getString();
        if (config != null && config.endsWith("cassandra.latest.yaml"))
            return List.<Object[]>of(new Object[]{ ALL_PATHS, -1L, true });
        return List.of(new Object[]{ ALL_PATHS, -1L, true },
                       new Object[]{ "{'text_paths': 'title, b.*, all', 'sources.all': 'title, sku, price, b.*'}", -1L, false },
                       new Object[]{ ALL_PATHS, 25L, false });
    }

    @Before
    public void leaveConditionsToTheDocuments()
    {
        ConditionChoice.readsWithoutIndex = readsWithoutIndex;
        maxRowsCounted = JsonFilteredKeys.maxRowsCounted;
        JsonFilteredKeys.maxRowsCounted = KEYS / 10;
        properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, mapped);
    }

    @After
    public void chooseAsUsual()
    {
        ConditionChoice.readsWithoutIndex = -1;
        JsonFilteredKeys.maxRowsCounted = maxRowsCounted;
        properties.close();
    }

    private static final int KEYS = 300;
    /** The paths for sorting, words, patterns and two other paths, one of them nested. */
    private static final List<String> PATHS = List.of("price", "title", "sku", "a", "b.c");
    private static final List<String> REFERENCE_PATHS = List.of("sku", "b.c");
    private static final List<String> VALUES = List.of("[null, {}]", "3", "3.5", "-7", "100", "true", "null", "{\"$date\": 1700000000000}",
                                                       ReferenceExample.FIRST_UUID, ReferenceExample.UUID, ReferenceExample.UUID_TEXT,
                                                       ReferenceExample.FIRST_OBJECT_ID, ReferenceExample.OBJECT_ID, ReferenceExample.OBJECT_ID_TEXT,
                                                       ReferenceExample.ARRAY,
                                                       "\"red\"", "\"\"", "\"MX-4410-B\"", "\"MX-4401\"", "\"blue shoes\"",
                                                       "{}", "{\"x\": 1}", "{\"x\": 1, \"y\": [\"red\"]}", "[]", "[3, \"red\"]", "[\"MX-4410-B\", \"blue\"]", "[{\"x\": 1}, 3]", "[[3]]", "[null, \"ink\"]", "[2, 60]", "[3.5, 40, \"MX-4401\"]", "[7, 7, 8, false]", "[3, \"" + "x".repeat(150) + "a\"]", "[\"" + "x".repeat(150) + "c\"]",
                                                       "{\"lat\": 52.37, \"lon\": 4.9}", "[3, {\"type\": \"Point\", \"coordinates\": [4.9, 52.37]}]");
    private static final int MAX_ROWS = 1000;

    private enum Way
    {
        NO_ORDER, BY_PATH, RANKED,
        /** By a start of a word that too many words have, so that the rows of the filter are read. */
        RANKED_NARROW,
        /** The entries of the index for some token ranges. */
        ENTRIES_BY_PATH, ENTRIES_RANKED,
        /** By the vector beside the document. */
        NEAREST,
        KEYS_LISTED, KEYS_TESTED
    }

    private static WithProperties withoutStatistics;

    private final Map<String, String> documents = new TreeMap<>();
    /** From a filter on a UUID, an object id or its text to a test of the id of a document. */
    private final Map<String, Predicate<String>> referenceFilters = new TreeMap<>();
    private final Map<String, MatchedDocument> parsed = new TreeMap<>();
    private final Map<String, DecoratedKey> keys = new TreeMap<>();
    private String index;

    @BeforeClass
    public static void forgetStatistics()
    {
        withoutStatistics = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0);
    }

    @AfterClass
    public static void keepStatistics()
    {
        withoutStatistics.close();
    }

    protected String indexClass()
    {
        return JsonIndex.class.getName();
    }

    private AbstractJsonIndex index()
    {
        return (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
    }

    private void createTableWithIndex()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, embedding vector<float, 2>)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'cosine'}");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = " + options);
    }

    private void write(Random random, int number) throws Exception
    {
        String id = "k" + number;
        List<String> members = new ArrayList<>();
        for (String path : PATHS)
        {
            String value = VALUES.get(random.nextInt(VALUES.size()));
            // most titles have a word of their own, and half of them one that others have
            if (path.equals("title") && random.nextInt(8) > 0)
                value = "\"" + (random.nextInt(2) == 0 ? "red " : "") + "word" + number + '"';
            if (path.equals("title") && number % 40 < 2)
                value = number % 40 == 0 ? "\"blue shoes\"" : "\"shoes and blue\"";
            if (path.equals("b.c"))
                members.add("\"b\": " + (random.nextInt(6) == 0 ? value : "{\"c\": " + value + '}'));
            else if (random.nextInt(6) > 0)
                members.add('"' + path + "\": " + value);
        }
        String document = '{' + String.join(", ", members) + '}';
        execute("INSERT INTO %s (id, doc, embedding) VALUES (?, ?, ?)", id, document, vector(new float[]{ 1, random.nextFloat() }));
        ObjectValue root = DocumentParser.parse(ByteBufferUtil.bytes(document), 1000, DocumentParser.UNLIMITED_VALUES).root();
        documents.put(id, document);
        parsed.put(id, new MatchedDocument(root, index().textPaths()));
        keys.put(id, getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes(id)));
    }

    /**
     * @return operands for the operator, in the form in which it is parsed
     */
    private static List<String> operands(Operator operator)
    {
        switch (operator)
        {
            case EQ:
            case NE:
                return List.of("3", "null", "\"red\"", "{\"$date\": 1700000000000}", "{\"x\": 1}", "[3, \"red\"]", "{}", "[]");
            case GT:
            case GTE:
            case LT:
            case LTE:
            case NOT_GT:
            case NOT_GTE:
            case NOT_LT:
            case NOT_LTE:
                return List.of("3", "\"blue shoes\"", "{\"$date\": 1700000000000}", "\"" + "x".repeat(150) + "b\"");
            case IN:
            case NOT_IN:
                return List.of("[3, \"red\"]", "[{\"x\": 1}, null]", "[]",
                               Stream.iterate(0, i -> i + 1).limit(40).map(String::valueOf).collect(Collectors.joining(", ", "[", ", \"red\"]")));
            case ALL:
            case NOT_ALL:
                return List.of("[3, \"red\"]", "[{\"x\": 1}]");
            case EXISTS:
            case NOT_EXISTS:
            case NULL:
            case NOT_NULL:
            case HAS_VALUE:
            case NOT_HAS_VALUE:
                return List.of("true");
            case SIZE:
            case NOT_SIZE:
                return List.of("0", "2", "{\"$gte\": 1}", "{\"$gt\": 0, \"$lte\": 2}", "{\"$lt\": 0}", "{\"$gt\": 4294967296}", "{\"$lt\": 4294967296}");
            case ELEM_MATCH:
            case NOT_ELEM_MATCH:
                return List.of("{\"$eq\": 3}", "{\"$eq\": null}", "{\"$eq\": {\"x\": 1}}", "{\"$in\": [\"red\", [3], []]}", "{\"$eq\": \"" + "x".repeat(150) + "b\"}",
                               "{\"$gte\": 3, \"$lt\": 50}", "{\"$gt\": 3, \"$lte\": 3.5}", "{\"$lte\": \"MX-4410-B\"}", "{\"$gt\": \"blue\"}", "{\"$gte\": true}", "{\"$gt\": 50, \"$lt\": 3}", "{\"$gt\": \"" + "x".repeat(150) + "b\"}", "{\"$gt\": \"w\", \"$lte\": \"" + "x".repeat(150) + "b\"}");
            case LIKE:
            case NOT_LIKE:
                return List.of("\"%4410%\"", "\"MX%\"", "\"%-B\"", "\"_ed\"", "\"MX-4410-B\"");
            case FUZZY:
            case NOT_FUZZY:
                return List.of("\"MX-4402\"", "{\"value\": \"rat\", \"exactEdits\": true}", "{\"value\": \"rad\", \"maxEdits\": 1, \"prefixLength\": 0}",
                               "{\"near\": \"rad\"}", "{\"near\": \"red\", \"maxEdits\": 0}");
            case REGEXP:
            case NOT_REGEXP:
                return List.of("\".*4410.*\"", "\"MX.*\"", "\"(r|b)ed\"", "\"MX-4410-B\"", "\"\"", "\".*\"");
            case GEO_WITHIN:
            case NOT_GEO_WITHIN:
                return List.of("{\"circle\": {\"center\": {\"lat\": 52.3, \"lon\": 4.8}, \"radius\": 20000}}",
                               "{\"box\": {\"southwest\": {\"lat\": 0, \"lon\": 170}, \"northeast\": {\"lat\": 90, \"lon\": 10}}}");
            default:
                throw new AssertionError("No operands for " + operator);
        }
    }

    private static String name(Operator operator)
    {
        switch (operator)
        {
            case NOT_IN:
                return "$nin";
            case NOT_GT:
            case NOT_GTE:
            case NOT_LT:
            case NOT_LTE:
            case NOT_ALL:
            case NOT_EXISTS:
            case NOT_NULL:
            case NOT_HAS_VALUE:
            case NOT_SIZE:
            case NOT_LIKE:
            case NOT_FUZZY:
            case NOT_REGEXP:
            case NOT_ELEM_MATCH:
            case NOT_GEO_WITHIN:
                // only under a $not
                return name(operator.negation());
            case ELEM_MATCH:
                return "$elemMatch";
            case GEO_WITHIN:
                return "$geoWithin";
            case HAS_VALUE:
                return "$hasValue";
            default:
                return '$' + operator.name().toLowerCase();
        }
    }

    private List<String> conditions(Operator operator)
    {
        List<String> conditions = new ArrayList<>();
        boolean isNegated = operator.name().startsWith("NOT_") && operator != Operator.NOT_IN;
        for (String path : PATHS)
        {
            for (String operand : operands(operator))
            {
                String condition = "{\"" + path + "\": {\"" + name(operator) + "\": " + operand + "}}";
                conditions.add(isNegated ? "{\"$not\": " + condition + '}' : condition);
            }
            for (ReferenceExample example : ReferenceExample.CONDITIONS)
            {
                if (!REFERENCE_PATHS.contains(path) || !example.operator.equals(name(operator)))
                    continue;
                String condition = example.filter(path);
                String filter = isNegated ? "{\"$not\": " + condition + '}' : condition;
                conditions.add(filter);
                referenceFilters.put(filter, id -> example.matches(documents.get(id), path) != isNegated);
            }
        }
        return conditions;
    }

    /**
     * @return filters of the kind, those that are under others too
     */
    private List<String> filters(Filter.Kind kind)
    {
        switch (kind)
        {
            case EVERY_DOCUMENT:
                return List.of("{}");
            case NOTHING:
                return List.of("{\"a\": {\"$in\": []}}");
            case CONDITION:
                List<String> conditions = new ArrayList<>(List.of("{\"_id\": \"k7\"}", "{\"_id\": {\"$ne\": \"k7\"}}", "{\"_id\": {\"$in\": [\"k7\", \"k8\", \"none\"]}}",
                                                                  "{\"_id\": {\"$gt\": \"k2\"}, \"a\": 3}", "{\"_id\": {\"$exists\": true}, \"sku\": {\"$like\": \"%4410%\"}}"));
                for (Operator operator : Operator.values())
                    conditions.addAll(conditions(operator));
                return conditions;
            case ELEMENTS:
                return List.of("{\"a\": {\"$elemMatch\": {\"x\": 1}}}",
                               "{\"a\": {\"$elemMatch\": {\"x\": 1, \"y\": {\"$exists\": false}}}}",
                               "{\"a\": {\"$elemMatch\": {\"\": {\"$ne\": 3}}}}",
                               "{\"a\": {\"$elemMatch\": {\"$or\": [{\"\": \"red\"}, {\"\": {\"$gt\": 3}}]}}}",
                               "{\"a\": {\"$elemMatch\": {\"&0\": 3}}}",
                               "{\"$not\": {\"a\": {\"$elemMatch\": {\"x\": 1}}}}",
                               "{\"$not\": {\"a\": {\"$elemMatch\": {\"\": {\"$ne\": 3}}}}}");
            case TEXT:
                return List.of("{\"title\": {\"$match\": \"red\"}}",
                               "{\"title\": {\"$match\": {\"query\": \"red shoes\", \"matchCriteria\": \"any\"}}}",
                               "{\"title\": {\"$match\": {\"query\": \"rad blue\", \"matchCriteria\": \"any\", \"fuzzy\": {\"maxEdits\": 1, \"prefixLength\": 0}}}}",
                               "{\"title\": {\"$match\": {\"query\": \"word1\", \"prefix\": true}}}",
                               "{\"title\": {\"$match\": {\"query\": \"rat\", \"fuzzy\": {\"exactEdits\": true}}}}",
                               "{\"title\": {\"$match\": {\"like\": \"%e%\"}}}",
                               "{\"title\": {\"$match\": {\"like\": \"%\"}}}",
                               "{\"title\": {\"$match\": {\"like\": \"%E%\", \"asWritten\": true}}}",
                               "{\"title, b.c\": {\"$match\": {\"word\": \"red\"}}}",
                               "{\"$not\": {\"title\": {\"$match\": {\"word\": \"Red\"}}}}",
                               "{\"title, b.c\": {\"$match\": {\"word\": [\"shoes\", \"Red\", \"word1\"]}}}",
                               "{\"$not\": {\"title\": {\"$match\": {\"word\": [\"red\", \"blue\"]}}}}",
                               "{\"title\": {\"$match\": {\"word\": []}}}",
                               "{\"title\": {\"$match\": {\"word\": \"word1\", \"fuzzy\": {\"maxEdits\": 1}}}}",
                               "{\"title, b.c\": {\"$match\": {\"near\": \"Rat\", \"maxEdits\": 1}}}",
                               "{\"$not\": {\"all\": {\"$match\": {\"near\": \"rat\"}}}}",
                               "{\"b.c\": {\"$match\": \"red\"}}",
                               "{\"all\": {\"$match\": \"red 3\"}}",
                               "{\"all\": {\"$match\": {\"query\": \"blue mx\", \"prefix\": true}}}",
                               "{\"$not\": {\"all\": {\"$match\": {\"like\": \"%\"}}}}",
                               "{\"title, b.c\": {\"$match\": {\"query\": \"blue sho\", \"prefix\": true}}}",
                               "{\"title, b.c\": {\"$match\": {\"like\": \"%\"}}}",
                               "{\"$not\": {\"b.c\": {\"$match\": {\"like\": \"%e%\"}}}}",
                               "{\"$not\": {\"title\": {\"$match\": {\"like\": \"_ED\"}}}}",
                               "{\"$not\": {\"title\": {\"$match\": \"red\"}}}",
                               "{\"$not\": {\"title\": {\"$match\": {\"query\": \"word1\", \"prefix\": true}}}}");
            case PHRASE:
                return List.of("{\"title\": {\"$phrase\": \"blue shoes\"}}",
                               "{\"b.c\": {\"$phrase\": \"blue shoes\"}}",
                               "{\"all\": {\"$phrase\": \"blue shoes\"}}",
                               "{\"title\": {\"$phrase\": \"shoes blue\"}}",
                               "{\"title\": {\"$phrase\": {\"query\": \"shoes blue\", \"slop\": 2}}}",
                               "{\"title\": {\"$phrase\": \"red word7\"}}",
                               "{\"$not\": {\"title\": {\"$phrase\": \"blue shoes\"}}}",
                               "{\"$not\": {\"title\": {\"$phrase\": \"shoes blue\"}}}");
            case AND:
            case OR:
                // each condition beside one of every other form
                List<String> groups = new ArrayList<>();
                List<String> others = List.of("{\"price\": {\"$gte\": 3}}", "{\"title\": {\"$match\": \"red\"}}", "{\"sku\": {\"$like\": \"%4410%\"}}", "{\"b.c\": {\"$ne\": 3}}");
                List<String> single = new ArrayList<>(filters(Filter.Kind.CONDITION));
                single.addAll(filters(Filter.Kind.ELEMENTS));
                single.addAll(filters(Filter.Kind.TEXT));
                single.addAll(filters(Filter.Kind.PHRASE));
                for (int i = 0; i < single.size(); i++)
                {
                    String other = others.get(i % others.size());
                    boolean and = kind == Filter.Kind.AND;
                    String group = "{\"" + (and ? "$and" : "$or") + "\": [" + single.get(i) + ", " + other + "]}";
                    groups.add(group);
                    Predicate<String> first = referenceFilters.get(single.get(i));
                    if (first != null)
                    {
                        Predicate<String> second = matcher(expression(other, ""));
                        referenceFilters.put(group, and ? first.and(second) : first.or(second));
                    }
                }
                // so many values cost more to look up than to compare in the few rows that the other condition leaves
                groups.add("{\"sku\": \"MX-4410-B\", \"price\": {\"$in\": [" + Stream.iterate(3, i -> i + 1).limit(500).map(String::valueOf).collect(Collectors.joining(", ")) + "]}}");
                groups.add("{\"$not\": {\"$or\": [{\"price\": 3}, {\"$and\": [{\"sku\": {\"$like\": \"%4410%\"}}, {\"$not\": {\"a\": \"red\"}}]}]}}");
                return groups;
            default:
                throw new AssertionError("No filters of kind " + kind);
        }
    }

    private static void collect(Filter filter, Set<Filter.Kind> kinds, Set<Operator> operators)
    {
        kinds.add(filter.kind());
        if (filter instanceof Filter.Group)
            ((Filter.Group) filter).members().forEach(member -> collect(member, kinds, operators));
        else if (filter instanceof Filter.Condition)
            operators.add(((Filter.Condition) filter).operator());
    }

    private JsonExpression expression(String filter, String sort)
    {
        return index().customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes("{\"filter\": " + filter + sort + '}'));
    }

    private Set<String> select(String filter, String sort)
    {
        String expression = "{\"filter\": " + filter + sort + '}';
        List<String> ids = executeSearch("SELECT id FROM %s WHERE expr(" + index + ", '" + expression.replace("%", "%%") + "') LIMIT " + MAX_ROWS)
                           .stream().map(row -> row.getString("id")).collect(Collectors.toList());
        assertThat(ids).doesNotHaveDuplicates();
        return new TreeSet<>(ids);
    }

    private static final String BY_PATH = ", \"sort\": {\"price\": -1}";
    private static final String BY_WORD = ", \"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"title\"}}";
    private static final String BY_VECTOR = ", \"sort\": {\"$vector\": [0.5, 1]}";
    private static final String BY_START_OF_WORD = ", \"sort\": {\"$search\": {\"query\": \"wo\", \"path\": \"title\", \"prefix\": true}}";

    private Set<String> idsWithWord(Set<String> ids, String start)
    {
        return ids.stream().filter(id -> hasWord(parsed.get(id).text(), start)).collect(Collectors.toCollection(TreeSet::new));
    }

    private static boolean hasWord(TextDocument document, String start)
    {
        TextDocument.Text text = document == null ? null : document.text(0);
        for (int i = 0; text != null && i < text.size(); i++)
        {
            if (new String(text.word(i), StandardCharsets.UTF_8).startsWith(start))
                return true;
        }
        return false;
    }

    private static boolean isIn(List<AbstractBounds<PartitionPosition>> ranges, DecoratedKey key)
    {
        return ranges.stream().anyMatch(range -> range.contains(key));
    }

    private Set<String> inRanges(Set<String> ids, List<AbstractBounds<PartitionPosition>> ranges)
    {
        return ids.stream().filter(id -> isIn(ranges, keys.get(id))).collect(Collectors.toCollection(TreeSet::new));
    }

    /**
     * @return the ids of the entries that the filter lets through, as a replica leaves out the others
     */
    private Set<String> entries(JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges, Set<String> accepted) throws Exception
    {
        Set<String> ids = new TreeSet<>();
        try (SortedEntries entries = index().sortedEntries(expression, ranges, null, MAX_ROWS, FBUtilities.nowInSeconds(), steps -> {}))
        {
            for (SortedEntries.Entry entry = entries.next(); entry != null; entry = entries.next())
            {
                assertThat(isIn(ranges, entry.place.key.partitionKey)).isTrue();
                ids.add(UTF8Type.instance.compose(entry.place.key.partitionKey.getKey()));
            }
        }
        ids.retainAll(accepted);
        return ids;
    }

    private Set<String> listed(FilteredKeys filtered, List<AbstractBounds<PartitionPosition>> ranges, Set<String> accepted) throws Exception
    {
        filtered.expected();
        List<RowKey> listed = new ArrayList<>();
        for (RowKey key = filtered.next(); key != null; key = filtered.next())
        {
            assertThat(isIn(ranges, key.partitionKey)).isTrue();
            listed.add(key);
        }
        assertThat(listed).isSorted().doesNotHaveDuplicates();
        Set<String> ids = listed.stream().map(key -> UTF8Type.instance.compose(key.partitionKey.getKey())).collect(Collectors.toCollection(TreeSet::new));
        ids.retainAll(accepted);
        return ids;
    }

    private Set<String> tested(FilteredKeys filtered, List<AbstractBounds<PartitionPosition>> ranges, Set<String> accepted) throws Exception
    {
        Set<String> ids = new TreeSet<>();
        List<RowKey> asked = keys.values().stream().filter(key -> isIn(ranges, key)).map(RowKey::of).sorted().collect(Collectors.toList());
        for (int i = 0; i < asked.size(); i += 100)
        {
            for (RowKey key : filtered.retain(asked.subList(i, Math.min(asked.size(), i + 100))))
                ids.add(UTF8Type.instance.compose(key.partitionKey.getKey()));
        }
        ids.retainAll(accepted);
        return ids;
    }

    /**
     * @param ranges for the ways that take some, the others search the whole ring
     */
    private void assertWay(Way way, String filter, Set<String> accepted, List<AbstractBounds<PartitionPosition>> ranges) throws Exception
    {
        boolean isEvery = expression(filter, "").query().filter().kind() == Filter.Kind.EVERY_DOCUMENT;
        switch (way)
        {
            case NO_ORDER:
                assertThat(select(filter, "")).isEqualTo(accepted);
                return;
            case BY_PATH:
                assertThat(select(filter, BY_PATH)).isEqualTo(accepted);
                return;
            case RANKED:
                assertThat(select(filter, BY_WORD)).isEqualTo(idsWithWord(accepted, "red"));
                return;
            case RANKED_NARROW:
                // not all words are searched for without a filter
                if (!isEvery)
                    assertThat(select(filter, BY_START_OF_WORD)).isEqualTo(idsWithWord(accepted, "wo"));
                return;
            case ENTRIES_BY_PATH:
                assertThat(entries(expression(filter, BY_PATH), ranges, accepted)).isEqualTo(inRanges(accepted, ranges));
                return;
            case ENTRIES_RANKED:
                JsonExpression ranked = expression(filter, BY_WORD);
                RankedText words = RankedText.of(ranked.query().sort().search(), index().statistics(ranked.query().sort().search(), null, null, steps -> {}), true);
                Set<String> withWord = idsWithWord(accepted, "red");
                assertThat(entries(ranked.withRankedText(words), ranges, withWord)).isEqualTo(inRanges(withWord, ranges));
                return;
            case NEAREST:
                assertThat(select(filter, BY_VECTOR)).isEqualTo(accepted);
                return;
            case KEYS_LISTED:
            case KEYS_TESTED:
                if (isEvery)
                    return;
                try (FilteredKeys filtered = index().filteredKeys(expression(filter, ""), ranges, FBUtilities.nowInSeconds(), steps -> {}))
                {
                    assertThat(way == Way.KEYS_LISTED ? listed(filtered, ranges, accepted) : tested(filtered, ranges, accepted)).isEqualTo(inRanges(accepted, ranges));
                }
                return;
            default:
                throw new AssertionError("No search for " + way);
        }
    }

    private List<AbstractBounds<PartitionPosition>> someRanges()
    {
        List<DecoratedKey> sorted = keys.values().stream().sorted().collect(Collectors.toList());
        List<AbstractBounds<PartitionPosition>> ranges = new ArrayList<>();
        for (int i = 10; i + 40 < sorted.size(); i += 60)
            ranges.add(Range.makeRowRange(new LongToken(sorted.get(i).getToken().getLongValue()), new LongToken(sorted.get(i + 40).getToken().getLongValue())));
        return ranges;
    }

    private Predicate<String> matcher(JsonExpression expression)
    {
        JsonMatcher matcher = new JsonMatcher(expression.conditions(), index().textPaths());
        return id -> matcher.matchesParsed(keys.get(id).getKey(), parsed.get(id));
    }

    private void assertEveryFilter() throws Exception
    {
        List<List<AbstractBounds<PartitionPosition>>> ranges = List.of(List.of(DataRange.allData(Murmur3Partitioner.instance).keyRange()), someRanges());
        Set<Filter.Kind> kinds = EnumSet.noneOf(Filter.Kind.class);
        Set<Operator> operators = EnumSet.noneOf(Operator.class);
        Set<Operator> telling = EnumSet.noneOf(Operator.class);
        int number = 0;
        for (Filter.Kind kind : Filter.Kind.values())
        {
            for (String filter : filters(kind))
            {
                JsonExpression expression = expression(filter, "");
                Set<Operator> ofFilter = EnumSet.noneOf(Operator.class);
                collect(expression.query().filter(), kinds, ofFilter);
                operators.addAll(ofFilter);
                Predicate<String> matches = referenceFilters.get(filter);
                Set<String> accepted = documents.keySet().stream()
                                                .filter(matches == null ? matcher(expression) : matches)
                                                .collect(Collectors.toCollection(TreeSet::new));
                if (kind == Filter.Kind.CONDITION && !accepted.isEmpty() && accepted.size() < documents.size())
                    telling.addAll(ofFilter);
                for (Way way : Way.values())
                {
                    try
                    {
                        assertWay(way, filter, accepted, ranges.get(number++ % ranges.size()));
                    }
                    catch (Throwable t)
                    {
                        throw new AssertionError(way + " with " + filter, t);
                    }
                }
            }
        }
        assertThat(kinds).isEqualTo(EnumSet.allOf(Filter.Kind.class));
        assertThat(operators).isEqualTo(EnumSet.allOf(Operator.class));
        assertThat(telling).as("a filter with the operator accepts some documents and refuses others").isEqualTo(EnumSet.allOf(Operator.class));
    }

    /**
     * Two batches of the first segment, no whole match in the second and one more match in the third.
     */
    @Test
    public void testBatchesOfCountedRows() throws Exception
    {
        JsonFilteredKeys.maxRowsCounted = 1600;
        createTableWithIndex();
        List<DecoratedKey> sorted = new ArrayList<>();
        for (int i = 0; i < 3500; i++)
            sorted.add(getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes("k" + i)));
        sorted.sort(null);
        String insert = "INSERT INTO %s (id, doc) VALUES (?, ?)";
        String both = "{\"kind\": \"x\", \"n\": 6}";
        for (int i = 0; i < sorted.size(); i++)
        {
            if (i == 1500 || i == 1501)
                continue;
            String doc = i < 1500 ? both : i < 2500 ? "{\"kind\": \"x\"}" : "{\"n\": 6}";
            execute(insert, UTF8Type.instance.compose(sorted.get(i).getKey()), doc);
        }
        flush();
        execute(insert, UTF8Type.instance.compose(sorted.get(1300).getKey()), "{}");
        new RowUpdateBuilder(currentTableMetadata(), 1000, UTF8Type.instance.compose(sorted.get(1500).getKey()))
        .add("doc", DocumentsOverLimits.notWhole().get("path")).build().applyUnsafe();
        flush();
        execute(insert, UTF8Type.instance.compose(sorted.get(1501).getKey()), both);
        flush();

        AbstractBounds<PartitionPosition> range = Range.makeRowRange(sorted.get(99).getToken(), sorted.get(3299).getToken());
        try (FilteredKeys filtered = index().filteredKeys(expression(both, ""), List.of(range), FBUtilities.nowInSeconds(), steps -> {}))
        {
            // The replacement may already be known at the count.
            assertThat(filtered.expected()).isBetween(1400L, 1401L);
            List<DecoratedKey> expected = new ArrayList<>(sorted.subList(100, 1502));
            expected.remove(sorted.get(1300));
            List<DecoratedKey> listed = new ArrayList<>();
            for (RowKey key = filtered.next(); key != null; key = filtered.next())
                listed.add(key.partitionKey);
            assertThat(listed).containsExactlyElementsOf(expected);
        }
    }

    @Test
    public void testInMemory() throws Exception
    {
        createTableWithIndex();
        Random random = new Random(11);
        for (int i = 0; i < KEYS + 50; i++)
            write(random, i % KEYS);
        assertEveryFilter();
    }

    /**
     * Some documents of the sstables are replaced by others in memory.
     */
    @Test
    public void testPartlyFlushed() throws Exception
    {
        createTableWithIndex();
        Random random = new Random(12);
        for (int i = 0; i < KEYS; i++)
        {
            write(random, i);
            if (i % 120 == 119)
                flush();
        }
        for (int i = 0; i < 50; i++)
            write(random, random.nextInt(KEYS));
        assertEveryFilter();
    }

    @Test
    public void testCompacted() throws Exception
    {
        createTableWithIndex();
        Random random = new Random(13);
        for (int part = 0; part < 2; part++)
        {
            for (int i = 0; i < KEYS; i++)
            {
                if (part == 0 || i % 5 == 0)
                    write(random, i);
            }
            flush();
        }
        compact();
        assertEveryFilter();
    }
}
