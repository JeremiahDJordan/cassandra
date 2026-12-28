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

package org.apache.cassandra.index.sai.cql;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.FakePeer;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.analyzer.AnalyzerEqOperatorSupport;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableMetadata;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Indexes with an analyzer on the entries of a map, whose values it analyzes.
 */
public class AnalyzedMapEntriesTest extends CollectionSearchTester
{
    private static final String[] ROWS = {
        "INSERT INTO %s (k, attrs) VALUES (1, {'color': 'Dark Red', 'size': 'large'})",
        "INSERT INTO %s (k, attrs) VALUES (2, {'color': 'light red'})",
        "INSERT INTO %s (k, attrs) VALUES (3, {'size': 'dark red'})",
        "INSERT INTO %s (k, attrs) VALUES (4, {'color': 'dark', 'size': 'red'})",
        "INSERT INTO %s (k, attrs) VALUES (5, {'color': ''})",
        "INSERT INTO %s (k) VALUES (6)",
        "INSERT INTO %s (k, attrs) VALUES (7, {'color': 'red, red and dark'})",
    };

    private void createTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, attrs map<text, text>, n int)");
    }

    private String createEntriesIndex(String options)
    {
        return createIndex("CREATE INDEX ON %s(ENTRIES(attrs)) USING 'sai' WITH OPTIONS = {" + options + '}');
    }

    private void checkRows() throws Throwable
    {
        assertMatches("attrs['color'] : 'red'", 1, 2, 7);
        assertMatches("attrs['color'] : 'RED dark'", 1, 7);
        assertMatches("attrs['size'] : 'red'", 3, 4);
        assertMatches("attrs['color'] : 'blue'");
        assertMatches("attrs['color'] : 'red blue'");
        assertMatches("attrs['shape'] : 'red'");
        // a value without terms matches nothing
        assertMatches("attrs['color'] : ''");

        assertMatches("attrs['color'] : 'red' AND attrs['color'] : 'dark'", 1, 7);
        assertMatches("attrs['color'] : 'red' AND attrs['size'] : 'large'", 1);
        assertMatches("attrs['color'] : 'light' OR attrs['size'] : 'dark red'", 2, 3);
        assertMatches("attrs['color'] : 'red' AND (attrs['size'] : 'large' OR attrs['color'] : 'light red')", 1, 2);
        assertMatches("attrs['color'] : 'red' AND attrs CONTAINS 'light red' ALLOW FILTERING", 2);
        assertMatches("attrs['color'] : 'red' AND attrs CONTAINS KEY 'size' ALLOW FILTERING", 1);
        assertMatches("attrs['color'] : 'dark' AND k = 4", 4);
        assertMatches("attrs['color'] : 'red' AND n = 1 ALLOW FILTERING");
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE attrs[?] : ?", "color", "dark red"), row(1), row(7));
    }

    @Test
    public void testMatches() throws Throwable
    {
        withFormats(() -> {
            createTable();
            createEntriesIndex("'index_analyzer': 'standard'");
            for (String insert : ROWS)
                execute(insert);
        }, this::checkRows);
    }

    @Test
    public void testMixedFormats() throws Throwable
    {
        createTable();
        createEntriesIndex("'index_analyzer': 'standard'");
        withMixedFormats(this::checkRows, ROWS);
    }

    @Test
    public void testIndexBuiltOnExistingRows() throws Throwable
    {
        createTable();
        for (String insert : ROWS)
            execute(insert);
        flush();
        createEntriesIndex("'index_analyzer': 'standard'");
        checkRows();
    }

    @Test
    public void testAnalyzers() throws Throwable
    {
        withFormats(() -> {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, lower map<text, text>, folded map<int, ascii>, stemmed map<text, text>, grams map<text, text>)");
            createIndex("CREATE INDEX ON %s(ENTRIES(lower)) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false', 'normalize': 'true', 'ascii': 'true'}");
            createIndex("CREATE INDEX ON %s(ENTRIES(folded)) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");
            createIndex("CREATE INDEX ON %s(ENTRIES(stemmed)) USING 'sai' WITH OPTIONS = {'index_analyzer': 'english'}");
            createIndex("CREATE INDEX ON %s(ENTRIES(grams)) USING 'sai' WITH OPTIONS = {" +
                        "'index_analyzer': '{\"tokenizer\": {\"name\": \"ngram\", \"args\": {\"minGramSize\": \"2\", \"maxGramSize\": \"3\"}}, \"filters\": [{\"name\": \"lowercase\"}]}', " +
                        "'query_analyzer': 'whitespace'}");
            execute("INSERT INTO %s (k, lower, folded, stemmed, grams) VALUES (1, {'a': 'Dark Café'}, {1: 'Red Shoe'}, {'a': 'the running shoes'}, {'a': 'Astra'})");
            execute("INSERT INTO %s (k, lower, folded, stemmed, grams) VALUES (2, {'a': 'dark'}, {2: 'red shoe'}, {'a': 'the'}, {'a': 'strange'})");
        }, () -> {
            // the whole value is one term
            assertMatches("lower['a'] : 'DARK CAFE'", 1);
            assertMatches("lower['a'] : 'dark'", 2);
            assertMatches("folded[1] : 'RED SHOE'", 1);
            assertMatches("folded[1] : 'red'");
            assertMatches("stemmed['a'] : 'run shoe'", 1);
            assertMatches("stemmed['a'] : 'the shoes'", 1);
            // only stop words
            assertMatches("stemmed['a'] : 'the'");
            assertMatches("grams['a'] : 'str'", 1, 2);
            assertMatches("grams['a'] : 'str ra'", 1, 2);
            assertMatches("grams['a'] : 'ast tra'", 1);
        });
    }

    @Test
    public void testUpdatesAndDeletions() throws Throwable
    {
        for (boolean flush : new boolean[]{ false, true })
        {
            createTable();
            createEntriesIndex("'index_analyzer': 'standard'");
            disableCompaction();
            for (int k = 1; k <= 7; k++)
                execute("INSERT INTO %s (k, attrs) VALUES (?, {'color': 'dark red', 'size': 'very large'})", k);
            if (flush)
                flush();

            execute("UPDATE %s SET attrs['color'] = 'light red' WHERE k = 1");
            execute("DELETE attrs['color'] FROM %s WHERE k = 2");
            execute("UPDATE %s SET attrs = {'color': 'dark'} WHERE k = 3");
            execute("DELETE attrs FROM %s WHERE k = 4");
            execute("DELETE FROM %s WHERE k = 5");
            execute("UPDATE %s SET attrs = attrs + {'shape': 'red'} WHERE k = 6");

            runThenFlushThenCompact(() -> {
                assertMatches("attrs['color'] : 'red'", 1, 6, 7);
                assertMatches("attrs['color'] : 'dark'", 3, 6, 7);
                assertMatches("attrs['color'] : 'light red'", 1);
                assertMatches("attrs['color'] : 'dark red'", 6, 7);
                assertMatches("attrs['size'] : 'large'", 1, 2, 6, 7);
                assertMatches("attrs['shape'] : 'red'", 6);
            });
        }
    }

    @Test
    public void testExpiration() throws Throwable
    {
        createTable();
        createEntriesIndex("'index_analyzer': 'standard'");
        execute("INSERT INTO %s (k, attrs) VALUES (1, {'color': 'dark red'})");
        execute("UPDATE %s USING TTL 1 SET attrs['size'] = 'very large' WHERE k = 1");
        execute("UPDATE %s USING TTL 1 SET attrs['color'] = 'light red' WHERE k = 2");
        TimeUnit.SECONDS.sleep(2);

        runThenFlushThenCompact(() -> {
            assertMatches("attrs['color'] : 'red'", 1);
            assertMatches("attrs['size'] : 'large'");
        });
    }

    @Test
    public void testClusteringsAndStaticMap() throws Throwable
    {
        withFormats(() -> {
            createTable("CREATE TABLE %s (p int, k int, s map<text, text> static, attrs map<text, text>, PRIMARY KEY (p, k))");
            createIndex("CREATE INDEX ON %s(ENTRIES(s)) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
            createEntriesIndex("'index_analyzer': 'standard'");
            execute("INSERT INTO %s (p, k, s, attrs) VALUES (0, 1, {'a': 'big shop'}, {'color': 'dark red'})");
            execute("INSERT INTO %s (p, k, attrs) VALUES (0, 2, {'color': 'light red'})");
            execute("INSERT INTO %s (p, k, s, attrs) VALUES (1, 3, {'a': 'small shop'}, {'color': 'red'})");
        }, () -> {
            assertMatches("attrs['color'] : 'red'", 1, 2, 3);
            assertMatches("attrs['color'] : 'red dark'", 1);
            assertMatches("s['a'] : 'big'", 1, 2);
            assertMatches("s['a'] : 'shop' AND attrs['color'] : 'light'", 2);
        });
    }

    /**
     * The keys of the entries are compared as they are, by the order of their type.
     */
    @Test
    public void testKeys() throws Throwable
    {
        withFormats(() -> {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, t map<text, text>, b map<blob, text>, d map<decimal, text>)");
            for (String column : new String[]{ "t", "b", "d" })
                createIndex("CREATE INDEX ON %s(ENTRIES(" + column + ")) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
            execute("INSERT INTO %s (k, t, b, d) VALUES (1, ?, {0x00: 'dark red'}, {1.0: 'dark red'})", map("a", "dark red"));
            execute("INSERT INTO %s (k, t, b, d) VALUES (2, ?, {0x0000: 'dark red'}, {1.00: 'light red'})", map("ab", "dark red"));
            execute("INSERT INTO %s (k, t, b, d) VALUES (3, ?, {0x0001: 'dark red', 0x: 'light'}, {10: 'dark red'})", map("a\0", "dark red"));
            execute("INSERT INTO %s (k, t, b, d) VALUES (4, ?, {0x: 'dark red'}, {1.01: 'dark red'})", map("a\0b", "dark red", "", "red"));
        }, () -> {
            for (String[] key : new String[][]{ { "a", "1" }, { "ab", "2" }, { "a\0", "3" }, { "a\0b", "4" } })
                assertRows(execute("SELECT k FROM %s WHERE t[?] : 'red dark'", key[0]), row(Integer.parseInt(key[1])));
            assertMatches("t[''] : 'red'", 4);
            assertMatches("b[0x00] : 'red dark'", 1);
            assertMatches("b[0x0000] : 'red dark'", 2);
            assertMatches("b[0x0001] : 'red'", 3);
            assertMatches("b[0x] : 'red'", 4);
            assertMatches("d[1] : 'red'", 1, 2);
            assertMatches("d[1.000] : 'red dark'", 1);
            assertMatches("d[1E+1] : 'dark'", 3);
            assertMatches("d[1.01] : 'dark'", 4);
        });
    }

    /**
     * The terms of a value are indexed with its key, so they can reach the limit of the size of analyzed terms when those of
     * the value are much smaller.
     */
    @Test
    public void testAnalyzedTermsOverMaxSize() throws Throwable
    {
        createTable();
        String index = createEntriesIndex("'index_analyzer': 'standard'");
        assertClientWarning(String.format(IndexContext.ANALYZED_VALUE_NOT_INDEXED_WARNING, "attrs", KEYSPACE, index),
                            "INSERT INTO %s (k, attrs) VALUES (1, ?)", map("k".repeat(100), "a ".repeat(100)));
        execute("INSERT INTO %s (k, attrs) VALUES (2, ?)", map("k", "a ".repeat(100)));
        assertMatches("attrs['k'] : 'a'", 2);
    }

    /**
     * Earlier versions ignored the analyzers of an index on map entries, so an existing one can have invalid ones. It
     * keeps working on the whole values, and can be dropped, and the table can be altered.
     */
    @Test
    public void testExistingIndexWithInvalidAnalyzer() throws Throwable
    {
        String[][] analyzers = { { "nonexistent", null }, { "{\"tokenizer\": 1", null }, { "standard", "nonexistent" } };
        for (String[] analyzer : analyzers)
        {
            createTable();
            for (String insert : ROWS)
                execute(insert);

            String options = "'index_analyzer': '" + analyzer[0] + '\'' + (analyzer[1] == null ? "" : ", 'query_analyzer': '" + analyzer[1] + '\'');
            assertThatThrownBy(() -> execute("CREATE INDEX ON %s(ENTRIES(attrs)) USING 'sai' WITH OPTIONS = {" + options + '}'))
                .isInstanceOf(InvalidRequestException.class);

            Map<String, String> existing = new HashMap<>();
            existing.put(IndexTarget.TARGET_OPTION_NAME, "entries(attrs)");
            existing.put(IndexTarget.CUSTOM_INDEX_OPTION_NAME, StorageAttachedIndex.class.getName());
            existing.put(LuceneAnalyzer.INDEX_ANALYZER, analyzer[0]);
            if (analyzer[1] != null)
                existing.put(LuceneAnalyzer.QUERY_ANALYZER, analyzer[1]);
            String index = currentTable() + "_invalid_idx";
            TableMetadata table = currentTableMetadata();
            IndexMetadata metadata = IndexMetadata.fromSchemaMetadata(index, IndexMetadata.Kind.CUSTOM, existing);
            SchemaTestUtil.announceTableUpdate(table.unbuild().indexes(table.indexes.with(metadata)).build());
            waitForTableIndexesQueryable();

            runThenFlushThenCompact(() -> {
                assertMatches("attrs['color'] = 'light red'", 2);
                assertMatches("attrs['color'] = 'red'");
                assertMatches("attrs['color'] > 'light'", 2, 7);
                assertInvalidMessage(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_ANALYZER_MATCHES_MESSAGE, "attrs"),
                                     "SELECT k FROM %s WHERE attrs['color'] : 'red'");
            });
            alterTable("ALTER TABLE %s ADD extra int");
            assertMatches("attrs['color'] = 'light red'", 2);
            dropIndex("DROP INDEX %s." + index);
            createEntriesIndex("'index_analyzer': 'standard'");
            assertMatches("attrs['color'] : 'red'", 1, 2, 7);
        }
    }

    /**
     * An = on an analyzed index is an analyzer match, with a warning, and != its negation, as on a text column.
     */
    @Test
    public void testEquals() throws Throwable
    {
        createTable();
        String index = createEntriesIndex("'index_analyzer': 'standard'");
        for (String insert : ROWS)
            execute(insert);

        assertClientWarning(String.format(AnalyzerEqOperatorSupport.EQ_RESTRICTION_ON_ANALYZED_WARNING, "attrs", index),
                            "SELECT k FROM %s WHERE attrs['color'] = 'red'");
        String unsupported = String.format(StatementRestrictions.HAS_UNSUPPORTED_INDEX_RESTRICTION_MESSAGE_SINGLE, "attrs");
        beforeAndAfterFlush(() -> {
            assertMatches("attrs['color'] = 'red'", 1, 2, 7);
            assertInvalidMessage(unsupported, "SELECT k FROM %s WHERE attrs['color'] != 'red'");
            assertMatches("attrs['color'] != 'red' ALLOW FILTERING", 3, 4, 5, 6);
            assertMatches("attrs['color'] : 'dark' AND attrs['size'] != 'red' ALLOW FILTERING", 1, 7);

            // the terms have no order that a range could use
            assertInvalidMessage(unsupported, "SELECT k FROM %s WHERE attrs['color'] > 'light'");
            assertMatches("attrs['color'] > 'light' ALLOW FILTERING", 2, 7);
        });
    }

    @Test
    public void testEqualsUnsupported() throws Throwable
    {
        createTable();
        createEntriesIndex("'index_analyzer': 'standard', 'equals_behaviour_when_analyzed': 'unsupported'");
        for (String insert : ROWS)
            execute(insert);

        beforeAndAfterFlush(() -> {
            assertInvalidMessage(String.format(StatementRestrictions.HAS_UNSUPPORTED_INDEX_RESTRICTION_MESSAGE_SINGLE, "attrs"),
                                 "SELECT k FROM %s WHERE attrs['color'] = 'light red'");
            assertMatches("attrs['color'] = 'light red' ALLOW FILTERING", 2);
            assertMatches("attrs['color'] = 'red' ALLOW FILTERING");
            assertMatches("attrs['color'] : 'red'", 1, 2, 7);
            assertMatches("attrs['color'] : 'red' AND attrs['color'] = 'light red' ALLOW FILTERING", 2);
        });
    }

    @Test
    public void testPlainAndAnalyzedIndexes() throws Throwable
    {
        createTable();
        String plain = createIndex("CREATE INDEX ON %s(ENTRIES(attrs)) USING 'sai'");
        String analyzed = createEntriesIndex("'index_analyzer': 'standard'");
        for (String insert : ROWS)
            execute(insert);

        beforeAndAfterFlush(() -> {
            assertMatches("attrs['color'] : 'red'", 1, 2, 7);
            assertMatches("attrs['color'] > 'light'", 2, 7);
            assertInvalidMessage("Column [attrs] equality predicate is ambiguous", "SELECT k FROM %s WHERE attrs['color'] = 'light red'");
            assertMatches("attrs['color'] = 'red' WITH included_indexes = {" + plain + '}');
            assertMatches("attrs['color'] = 'light red' WITH included_indexes = {" + plain + '}', 2);
            assertMatches("attrs['color'] = 'red' WITH included_indexes = {" + analyzed + '}', 1, 2, 7);
        });

        dropIndex("DROP INDEX %s." + analyzed);
        createEntriesIndex("'index_analyzer': 'standard', 'equals_behaviour_when_analyzed': 'unsupported'");
        assertMatches("attrs['color'] = 'light red'", 2);
        assertMatches("attrs['color'] = 'red'");
        assertMatches("attrs['color'] : 'red'", 1, 2, 7);
    }

    @Test
    public void testInvalidIndexes()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<text, int>, f frozen<map<text, text>>)");
        assertThatThrownBy(() -> execute("CREATE INDEX ON %s(ENTRIES(m)) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(String.format(StorageAttachedIndex.MAP_ENTRIES_ANALYZER_ERROR, "m", "int"));
        for (String option : new String[]{ "'case_sensitive': 'false'", "'normalize': 'true'", "'ascii': 'true'" })
            assertThatThrownBy(() -> execute("CREATE INDEX ON %s(ENTRIES(m)) USING 'sai' WITH OPTIONS = {" + option + '}'))
                .hasMessageContaining("cannot be analyzed");
        assertThatThrownBy(() -> execute("CREATE INDEX ON %s(FULL(f)) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}"))
            .hasMessageContaining("because it's a frozen collection");
    }

    @Test
    public void testInvalidQueries() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, attrs map<text, text>, plain map<text, text>, keys map<text, text>, l list<text>)");
        createEntriesIndex("'index_analyzer': 'standard'");
        createIndex("CREATE INDEX ON %s(ENTRIES(plain)) USING 'sai'");
        createIndex("CREATE INDEX ON %s(KEYS(keys)) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");

        for (String column : new String[]{ "plain", "keys" })
            assertInvalidMessage(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_ANALYZER_MATCHES_MESSAGE, column),
                                 "SELECT k FROM %s WHERE " + column + "['color'] : 'red' ALLOW FILTERING");
        assertInvalidMessage("cannot be restricted by a ':' relation", "SELECT k FROM %s WHERE attrs : 'red'");
        assertInvalidMessage("Indexes on list entries (l[index] = value) are not currently supported", "SELECT k FROM %s WHERE l[0] : 'red'");
        assertInvalidMessage("Unsupported null map value for column attrs", "SELECT k FROM %s WHERE attrs['color'] : ?", (Object) null);
        assertInvalidMessage(String.format(StatementRestrictions.BM25_ORDERING_REQUIRES_ANALYZED_INDEX_MESSAGE, "attrs"),
                             "SELECT k FROM %s ORDER BY attrs BM25 OF {'color': 'red'} LIMIT 1");
    }

    @Test
    public void testCreationRequiresSupportingNodes() throws Throwable
    {
        createTable();
        String create = "CREATE INDEX ON %s(ENTRIES(attrs)) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}";
        try (FakePeer peer = new FakePeer("127.0.0.2").alive(true))
        {
            for (int version : new int[]{ MessagingService.VERSION_50, MessagingService.VERSION_DS_22,
                                          MessagingService.VERSION_DS_30, MessagingService.VERSION_DSE_68 })
            {
                peer.messagingVersion(version);
                assertThatThrownBy(() -> execute(create))
                    .isInstanceOf(InvalidRequestException.class)
                    .hasMessage(String.format(StorageAttachedIndex.MAP_ENTRIES_ANALYZER_UNSUPPORTED_BY_NODES_MESSAGE,
                                              "attrs", Collections.singleton(peer.address)));
            }
            peer.messagingVersion(MessagingService.VERSION_DS_23);
            createIndex(create);
        }
    }
}
