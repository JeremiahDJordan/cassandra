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

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENABLE_DEEP_PAGING;
import static org.junit.Assert.assertEquals;

/**
 * Uniformity test across all six SAI string pattern operators:
 * whole-value LIKE, FUZZY, REGEX/RLIKE and analyzed-token TOKEN_LIKE, TOKEN_FUZZY, TOKEN_REGEX/TOKEN_RLIKE.
 */
public class PatternOperatorsParityTest extends SAITester.Versioned
{
    private StorageCompatibilityMode savedMode;
    private final WithProperties properties = new WithProperties();

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data()
    {
        return List.of(new Object[]{ Version.GA }, new Object[]{ Version.JA });
    }

    @Before
    public void setUpMode()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    @After
    public void tearDownMode()
    {
        properties.close();
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    private void createMatrixTable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, whole text, analyzed text, both_col text, raw text, folded text, " +
                    "a_whole ascii, a_analyzed ascii, a_both ascii, a_raw ascii, " +
                    "l list<text>, s set<text>, m map<text, text>)");
        createIndex("CREATE INDEX idx_whole ON %s (whole) USING 'sai'");
        createIndex("CREATE INDEX idx_analyzed ON %s (analyzed) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE INDEX idx_both_plain ON %s (both_col) USING 'sai'");
        createIndex("CREATE INDEX idx_both_tok ON %s (both_col) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE INDEX idx_folded ON %s (folded) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");

        createIndex("CREATE INDEX idx_a_whole ON %s (a_whole) USING 'sai'");
        createIndex("CREATE INDEX idx_a_analyzed ON %s (a_analyzed) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE INDEX idx_a_both_plain ON %s (a_both) USING 'sai'");
        createIndex("CREATE INDEX idx_a_both_tok ON %s (a_both) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");

        insertRow(1, "Error", "Error");
        insertRow(2, "Red Error", "Red");
        insertRow(3, "a", "a");
        insertRow(4, "!!!", "!!!");
        insertRow(5, "", "");
        execute("INSERT INTO %s (k) VALUES (6)");
    }

    private void insertRow(int k, String textVal, String asciiVal) throws Throwable
    {
        execute("INSERT INTO %s (k, whole, analyzed, both_col, raw, folded, a_whole, a_analyzed, a_both, a_raw) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                k, textVal, textVal, textVal, textVal, textVal, asciiVal, asciiVal, asciiVal, asciiVal);
    }

    @Test
    public void testIndexSelectionAllowFilteringAndErrors() throws Throwable
    {
        createMatrixTable();

        // Whole-value operators match row 1 ("Error") and never match row 2 ("Red Error").
        String[][] wholeOps = {
            { "LIKE 'Err%%'", "TOKEN_LIKE" },
            { "FUZZY 'Eror'~1", "TOKEN_FUZZY" },
            { "REGEX 'Err.*'", "TOKEN_REGEX" },
            { "RLIKE 'Err.*'", "TOKEN_REGEX" }
        };
        // Token operators match rows 1 ("Error") and 2 ("Red Error") on standard-analyzed text.
        String[][] tokenOps = {
            { "TOKEN_LIKE 'Err%%'", "LIKE" },
            { "TOKEN_FUZZY 'Eror'~1", "FUZZY" },
            { "TOKEN_REGEX 'err.*'", "REGEX" },
            { "TOKEN_RLIKE 'err.*'", "REGEX" }
        };

        beforeAndAfterFlush(() -> {
            for (String[] spec : wholeOps)
            {
                String pred = spec[0];
                String expectedHint = "Use " + spec[1] + " to match analyzed tokens.";

                // whole-value index only -> matches whole value
                assertSelects("whole " + pred, 1);
                // dual indexes -> always chooses whole-value index
                assertSelects("both_col " + pred, 1);
                // unindexed -> requires ALLOW FILTERING, then matches whole value
                assertInvalidMessage(StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE,
                                     "SELECT k FROM %s WHERE raw " + pred);
                assertSelects("raw " + pred + " ALLOW FILTERING", 1);
                // analyzed index only -> refused even with ALLOW FILTERING, naming counterpart
                assertInvalidMessage(expectedHint, "SELECT k FROM %s WHERE analyzed " + pred);
                assertInvalidMessage(expectedHint, "SELECT k FROM %s WHERE analyzed " + pred + " ALLOW FILTERING");
                assertInvalidMessage(expectedHint, "SELECT k FROM %s WHERE NOT (analyzed " + pred + ") ALLOW FILTERING");
                assertInvalidMessage(expectedHint, "SELECT FACET(QUERIES (analyzed " + pred + ")) FROM %s");
                // dual indexes with hint excluding whole-value index -> refused naming counterpart;
                // forcing the incompatible analyzed index via included_indexes is refused by index hints
                assertInvalidMessage("It's not possible to use all the specified included indexes with this query.",
                                     "SELECT k FROM %s WHERE both_col " + pred + " WITH included_indexes = {idx_both_tok}");
                assertInvalidMessage(expectedHint, "SELECT k FROM %s WHERE both_col " + pred + " WITH excluded_indexes = {idx_both_plain}");
            }

            for (String[] spec : tokenOps)
            {
                String pred = spec[0];
                String expectedHint = "Use " + spec[1] + " to match whole values.";

                // analyzed index only -> matches any token
                assertSelects("analyzed " + pred, 1, 2);
                // dual indexes -> always chooses analyzed index
                assertSelects("both_col " + pred, 1, 2);
                // whole-value index only -> refused even with ALLOW FILTERING, naming counterpart
                assertInvalidMessage(expectedHint, "SELECT k FROM %s WHERE whole " + pred);
                assertInvalidMessage(expectedHint, "SELECT k FROM %s WHERE whole " + pred + " ALLOW FILTERING");
                assertInvalidMessage(expectedHint, "SELECT k FROM %s WHERE NOT (whole " + pred + ") ALLOW FILTERING");
                assertInvalidMessage(expectedHint, "SELECT FACET(QUERIES (whole " + pred + ")) FROM %s");
                assertInvalidMessage(expectedHint, "SELECT FACET(QUERIES (NOT (whole " + pred + "))) FROM %s");
                // unindexed -> refused even with ALLOW FILTERING, naming counterpart
                assertInvalidMessage(expectedHint, "SELECT k FROM %s WHERE raw " + pred);
                assertInvalidMessage(expectedHint, "SELECT k FROM %s WHERE raw " + pred + " ALLOW FILTERING");
                assertInvalidMessage(expectedHint, "SELECT FACET(QUERIES (raw " + pred + ")) FROM %s");
                // dual indexes with hint excluding analyzed index -> refused naming counterpart;
                // forcing the incompatible whole-value index via included_indexes is refused by index hints
                assertInvalidMessage("It's not possible to use all the specified included indexes with this query.",
                                     "SELECT k FROM %s WHERE both_col " + pred + " WITH included_indexes = {idx_both_plain}");
                assertInvalidMessage(expectedHint, "SELECT k FROM %s WHERE both_col " + pred + " WITH excluded_indexes = {idx_both_tok}");
            }

            // ASCII columns support all 6 operators with the same whole-value vs analyzed split.
            assertSelects("a_whole LIKE 'Err%%'", 1);
            assertSelects("a_whole FUZZY 'Eror'~1", 1);
            assertSelects("a_whole REGEX 'Err.*'", 1);
            assertSelects("a_both LIKE 'Err%%'", 1);
            assertSelects("a_both FUZZY 'Eror'~1", 1);
            assertSelects("a_both RLIKE 'Err.*'", 1);
            assertSelects("a_raw LIKE 'Err%%' ALLOW FILTERING", 1);
            assertSelects("a_raw FUZZY 'Eror'~1 ALLOW FILTERING", 1);
            assertSelects("a_raw REGEX 'Err.*' ALLOW FILTERING", 1);

            assertSelects("a_analyzed TOKEN_LIKE 'ERR%%'", 1);
            assertSelects("a_analyzed TOKEN_FUZZY 'EROR'~1", 1);
            assertSelects("a_analyzed TOKEN_REGEX 'err.*'", 1);
            assertEmpty(execute("SELECT k FROM %s WHERE a_analyzed TOKEN_REGEX 'Err.*'"));
            assertSelects("a_both TOKEN_LIKE 'ERR%%'", 1);
            assertSelects("a_both TOKEN_FUZZY 'EROR'~1", 1);
            assertSelects("a_both TOKEN_RLIKE 'err.*'", 1);
            assertInvalidMessage("Use TOKEN_LIKE to match analyzed tokens.", "SELECT k FROM %s WHERE a_analyzed LIKE 'Err%%' ALLOW FILTERING");
            assertInvalidMessage("Use TOKEN_FUZZY to match analyzed tokens.", "SELECT k FROM %s WHERE a_analyzed FUZZY 'Eror'~1 ALLOW FILTERING");
            assertInvalidMessage("Use TOKEN_REGEX to match analyzed tokens.", "SELECT k FROM %s WHERE a_analyzed REGEX 'Err.*' ALLOW FILTERING");
            assertInvalidMessage("Use LIKE to match whole values.", "SELECT k FROM %s WHERE a_whole TOKEN_LIKE 'err%%' ALLOW FILTERING");
            assertInvalidMessage("Use FUZZY to match whole values.", "SELECT k FROM %s WHERE a_whole TOKEN_FUZZY 'eror'~1 ALLOW FILTERING");
            assertInvalidMessage("Use REGEX to match whole values.", "SELECT k FROM %s WHERE a_whole TOKEN_REGEX 'err.*' ALLOW FILTERING");
        });
    }

    @Test
    public void testNegationEmptyAndNullSemantics() throws Throwable
    {
        createMatrixTable();

        beforeAndAfterFlush(() -> {
            // Whole-value operators on indexed and unindexed columns
            for (String col : List.of("whole", "raw"))
            {
                String suffix = col.equals("raw") ? " ALLOW FILTERING" : "";
                checkComplement(col + " LIKE '_%%'", suffix, 1, 2, 3, 4);
                checkComplement(col + " LIKE 'Err%%'", suffix, 1);
                checkComplement(col + " FUZZY ''~0", suffix, 5);
                checkComplement(col + " FUZZY 'a'~1", suffix, 3, 5);
                checkComplement(col + " REGEX ''", suffix, 5);
                checkComplement(col + " REGEX '.*'", suffix, 1, 2, 3, 4, 5);
                checkComplement(col + " RLIKE 'a?'", suffix, 3, 5);
                // short form works for LIKE
                assertSelects(col + " NOT LIKE 'Err%%'" + suffix, 2, 3, 4, 5, 6);
            }

            // Token operators on standard analyzer: row 4 ("!!!"), row 5 (""), row 6 (null) have no tokens.
            checkComplement("analyzed TOKEN_LIKE '_%%'", "", 1, 2, 3);
            checkComplement("analyzed TOKEN_FUZZY 'a'~1", "", 3);
            checkComplement("analyzed TOKEN_REGEX ''", "");
            checkComplement("analyzed TOKEN_REGEX '.*'", "", 1, 2, 3);
            checkComplement("analyzed TOKEN_RLIKE 'a?'", "", 3);

            // Token operators on non-tokenizing analyzer (case_sensitive: false): row 4 ("!!!") is a token, row 5 ("") never is.
            checkComplement("folded TOKEN_LIKE '_%%'", "", 1, 2, 3, 4);
            checkComplement("folded TOKEN_FUZZY 'a'~1", "", 3);
            checkComplement("folded TOKEN_REGEX ''", "");
            checkComplement("folded TOKEN_REGEX '.*'", "", 1, 2, 3, 4);
            checkComplement("folded TOKEN_RLIKE 'a?'", "", 3);

            // Empty query term refused for TOKEN_FUZZY on all analyzed indexes (including case_sensitive: false)
            assertInvalidMessage("TOKEN_FUZZY requires a single analyzed term", "SELECT k FROM %s WHERE analyzed TOKEN_FUZZY ''~0");
            assertInvalidMessage("TOKEN_FUZZY requires a single analyzed term", "SELECT k FROM %s WHERE folded TOKEN_FUZZY ''~0");

            // Short form NOT <op> is only valid for LIKE
            for (String bad : List.of("whole NOT FUZZY 'a'", "whole NOT REGEX 'a'", "whole NOT RLIKE 'a'",
                                      "analyzed NOT TOKEN_LIKE 'a'", "analyzed NOT TOKEN_FUZZY 'a'",
                                      "analyzed NOT TOKEN_REGEX 'a'", "analyzed NOT TOKEN_RLIKE 'a'"))
                assertInvalidThrow(SyntaxException.class, "SELECT k FROM %s WHERE " + bad);
        });

        // Primary key negations and positive token patterns refused for all primary key columns,
        // and whole-value patterns on an analyzed clustering column never suggest TOKEN_*.
        createTable("CREATE TABLE %s (pk text, ck text, v text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s (ck) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (String pred : List.of("LIKE 'a%%'", "FUZZY 'a'", "REGEX 'a'", "RLIKE 'a'",
                                   "TOKEN_LIKE 'a%%'", "TOKEN_FUZZY 'a'", "TOKEN_REGEX 'a'", "TOKEN_RLIKE 'a'"))
            assertInvalidMessage("is not supported on primary key column pk",
                                 "SELECT pk FROM %s WHERE NOT (pk " + pred + ") ALLOW FILTERING");
        for (String col : List.of("pk", "ck"))
        {
            for (String pred : List.of("TOKEN_LIKE 'a%%'", "TOKEN_FUZZY 'a'", "TOKEN_REGEX 'a'", "TOKEN_RLIKE 'a'"))
                assertInvalidMessage("is not supported on primary key column " + col,
                                     "SELECT pk FROM %s WHERE " + col + ' ' + pred + " ALLOW FILTERING");
        }
        assertInvalidWithoutHint("SELECT pk FROM %s WHERE ck LIKE 'a%%' ALLOW FILTERING",
                                 "Index on column ck does not support LIKE restrictions.", "TOKEN_LIKE");
        assertInvalidWithoutHint("SELECT pk FROM %s WHERE ck FUZZY 'a'~1 ALLOW FILTERING",
                                 "FUZZY is not supported on column ck", "TOKEN_FUZZY");
        assertInvalidWithoutHint("SELECT pk FROM %s WHERE ck REGEX 'a.*' ALLOW FILTERING",
                                 "REGEX is not supported on column ck", "TOKEN_REGEX");
    }

    @Test
    public void testCompositionOrderingFacetsPagingAndCollections() throws Throwable
    {
        requireNetwork();
        properties.set(SAI_ENABLE_DEEP_PAGING, true);
        createMatrixTable();

        beforeAndAfterFlush(() -> {
            // Whole-value operators refuse a second positive pattern on the same column
            assertInvalidMessage("whole cannot be restricted by more than one relation",
                                 "SELECT k FROM %s WHERE whole LIKE 'E%%' AND whole LIKE '%%r'");
            assertInvalidMessage("whole cannot be restricted by more than one relation",
                                 "SELECT k FROM %s WHERE whole FUZZY 'Error'~1 AND whole FUZZY 'Eror'~1");
            assertInvalidMessage("whole cannot be restricted by more than one relation",
                                 "SELECT k FROM %s WHERE whole REGEX 'E.*' AND whole REGEX '.*r'");

            // Token operators compose freely with each other, :, negations, and BM25 on the same column
            assertSelects("analyzed TOKEN_LIKE 'r%%' AND analyzed TOKEN_REGEX 'err.*' AND analyzed TOKEN_FUZZY 'eror'~1", 2);
            assertSelects("analyzed : 'error' AND analyzed TOKEN_REGEX 'r.*' AND NOT (analyzed TOKEN_FUZZY 'a'~0)", 2);
            assertRows(execute("SELECT k FROM %s WHERE analyzed TOKEN_LIKE 'e%%' AND analyzed TOKEN_REGEX 'r.*' " +
                               "AND analyzed TOKEN_FUZZY 'eror'~1 ORDER BY analyzed BM25 OF 'error' LIMIT 5"),
                       row(2));

            // OR across whole-value and token operators
            assertSelects("whole LIKE 'a' OR analyzed TOKEN_REGEX 'err.*'", 1, 2, 3);
            assertSelects("whole FUZZY 'a'~0 OR analyzed TOKEN_FUZZY 'rde'~1", 2, 3);
            assertSelects("whole REGEX '!!!' OR analyzed TOKEN_LIKE 'red'", 2, 4);

            // ORDER BY and sorted paging with whole-value, dual-indexed token, and normalized token operators
            assertPaged("SELECT k FROM %s WHERE whole REGEX '.*' ORDER BY whole ASC", List.of(5, 4, 1, 2, 3));
            assertPaged("SELECT k FROM %s WHERE whole FUZZY 'Error'~1 ORDER BY whole ASC", List.of(1));
            assertRows(execute("SELECT k FROM %s WHERE both_col TOKEN_LIKE 'err%%' ORDER BY both_col ASC LIMIT 5"), row(1), row(2));
            assertRows(execute("SELECT k FROM %s WHERE both_col TOKEN_REGEX 'err.*' ORDER BY both_col ASC LIMIT 5"), row(1), row(2));
            assertRows(execute("SELECT k FROM %s WHERE both_col TOKEN_RLIKE 'err.*' ORDER BY both_col DESC LIMIT 5"), row(2), row(1));
            assertRows(execute("SELECT k FROM %s WHERE both_col TOKEN_FUZZY 'eror'~1 ORDER BY both_col ASC LIMIT 5"), row(1), row(2));
            assertPaged("SELECT k FROM %s WHERE folded TOKEN_REGEX '.*' ORDER BY NORMALIZED(folded) ASC", List.of(4, 3, 1, 2));
            assertPaged("SELECT k FROM %s WHERE folded TOKEN_FUZZY 'eror'~1 ORDER BY NORMALIZED(folded) ASC", List.of(1));
            assertPaged("SELECT k FROM %s WHERE NOT (folded TOKEN_REGEX 'err.*') ORDER BY NORMALIZED(folded) ASC", List.of(5, 4, 3, 2));

            // Facets across all 6 operators
            assertRows(execute("SELECT FACET(QUERIES (whole LIKE 'Err%%' AS l, whole FUZZY 'Eror'~1 AS f, whole REGEX 'Err.*' AS r, " +
                               "analyzed TOKEN_LIKE 'err%%' AS tl, analyzed TOKEN_FUZZY 'eror'~1 AS tf, analyzed TOKEN_REGEX 'err.*' AS tr)) FROM %s"),
                       row("queries", "tl", 2L), row("queries", "tf", 2L), row("queries", "tr", 2L),
                       row("queries", "l", 1L), row("queries", "f", 1L), row("queries", "r", 1L));

            // Collections and map entries refused across all 6 operators
            for (String op : List.of("LIKE 'a%%'", "FUZZY 'a'~1", "REGEX 'a.*'", "RLIKE 'a.*'",
                                     "TOKEN_LIKE 'a%%'", "TOKEN_FUZZY 'a'~1", "TOKEN_REGEX 'a.*'", "TOKEN_RLIKE 'a.*'"))
            {
                for (String col : List.of("l", "s", "m"))
                    assertInvalidThrow(InvalidRequestException.class, "SELECT k FROM %s WHERE " + col + ' ' + op + " ALLOW FILTERING");
                assertInvalidThrow(InvalidRequestException.class, "SELECT k FROM %s WHERE m['k'] " + op);
            }
        });
    }

    private void assertPaged(String query, List<Integer> expected) throws Throwable
    {
        ResultSet rs = executeNetWithPaging(query, 2);
        List<Integer> actual = new ArrayList<>();
        for (Row row : rs)
            actual.add(row.getInt(0));
        assertEquals(query, expected, actual);
    }

    private void checkComplement(String predicate, String suffix, Integer... matchingKeys) throws Throwable
    {
        assertSelects(predicate + suffix, matchingKeys);
        Set<Integer> expectedNegated = new TreeSet<>(List.of(1, 2, 3, 4, 5, 6));
        for (Integer k : matchingKeys)
            expectedNegated.remove(k);
        assertSelects("NOT (" + predicate + ')' + suffix, expectedNegated.toArray(new Integer[0]));
    }

    private void assertInvalidWithoutHint(String query, String expectedMessage, String forbiddenSubstring) throws Throwable
    {
        try
        {
            execute(query);
            throw new AssertionError("Expected InvalidRequestException for: " + query);
        }
        catch (InvalidRequestException e)
        {
            assertEquals(expectedMessage, e.getMessage());
            if (e.getMessage().contains(forbiddenSubstring))
                throw new AssertionError("Unexpected hint '" + forbiddenSubstring + "' in: " + e.getMessage());
        }
    }

    private void assertSelects(String where, Integer... expectedKeys) throws Throwable
    {
        List<Integer> actual = new ArrayList<>();
        for (UntypedResultSet.Row row : execute("SELECT k FROM %s WHERE " + where))
            actual.add(row.getInt("k"));
        assertEquals(where, new TreeSet<>(List.of(expectedKeys)), new TreeSet<>(actual));
        assertEquals(where, expectedKeys.length, actual.size());
    }
}
