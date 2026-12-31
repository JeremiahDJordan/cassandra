/*
 * Copyright DataStax, Inc.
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
package org.apache.cassandra.db.guardrails;


import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.lang.String.format;
import static org.junit.Assert.assertNotNull;

/**
 * Tests the guardrail for the number of column value filters per SELECT query, {@link Guardrails#queryFilters}.
 */
public class GuardrailQueryFiltersTest extends ThresholdTester
{
    private static final int WARN_THRESHOLD = 2;
    private static final int FAIL_THRESHOLD = 4;

    public GuardrailQueryFiltersTest()
    {
        super(WARN_THRESHOLD,
              FAIL_THRESHOLD,
              Guardrails.queryFilters,
              Guardrails::setQueryFiltersThreshold,
              Guardrails::getQueryFiltersWarnThreshold,
              Guardrails::getQueryFiltersFailThreshold);
    }

    @Test
    public void testDocuments() throws Throwable
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        try
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
            String index = createIndex("CREATE CUSTOM INDEX ON %s(doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
            assertValid("SELECT * FROM %s WHERE doc.a = 1 AND doc.title : 'red'");
            assertWarns("SELECT * FROM %s WHERE doc.a = 1 AND doc.title : 'red shoes'", 3);
            assertWarns("SELECT * FROM %s WHERE doc.a > 1 AND (doc.b IN (1, 2) OR doc.c != 3) AND doc.d IS NOT NULL", 3);
            assertFails("SELECT * FROM %s WHERE doc.a = 1 AND doc.b = 2 AND NOT (doc.c = 3) AND doc.title : 'red shoes'", 5);
            assertFails("SELECT * FROM %s WHERE doc.a = 1 AND expr(" + index + ", '{\"filter\": {\"b\": 1, \"c\": 1, \"d\": 1, \"e\": 1}}')", 5);
            assertWarns("SELECT * FROM %s WHERE doc.a = 1 ORDER BY doc.title BM25 OF 'red shoes' LIMIT 1", 3);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void testQueryFilters() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 int, c1 int, c2 int, x text, y text, z text, PRIMARY KEY((k1, k2), c1, c2))");

        String x = createIndex("CREATE CUSTOM INDEX ON %s(x) " +
                               "USING 'org.apache.cassandra.index.sai.StorageAttachedIndex' " +
                               "WITH OPTIONS = { 'index_analyzer': 'standard' }");

        String y = createIndex("CREATE CUSTOM INDEX ON %s(y) " +
                               "USING 'org.apache.cassandra.index.sai.StorageAttachedIndex' " +
                               "WITH OPTIONS = { 'index_analyzer': 'standard' }");

        createIndex("CREATE CUSTOM INDEX ON %s(z) USING 'org.apache.cassandra.index.sai.StorageAttachedIndex'");

        // single column, single expression (analyzed)
        assertValid("SELECT * FROM %s WHERE x : '1'");
        assertValid("SELECT * FROM %s WHERE x : '1 2'");
        assertWarns("SELECT * FROM %s WHERE x : '1 2 3'", 3);
        assertWarns("SELECT * FROM %s WHERE x : '1 2 3 4'", 4);
        assertFails("SELECT * FROM %s WHERE x : '1 2 3 4 5'", 5);
        assertFails("SELECT * FROM %s WHERE x : '1 2 3 4 5 6'", 6);

        // single column, single expression (not analyzed)
        assertValid("SELECT * FROM %s WHERE z = '1'");
        assertValid("SELECT * FROM %s WHERE z = '1 2'");
        assertValid("SELECT * FROM %s WHERE z = '1 2 3'");
        assertValid("SELECT * FROM %s WHERE z = '1 2 3 4'");
        assertValid("SELECT * FROM %s WHERE z = '1 2 3 4 5'");
        assertValid("SELECT * FROM %s WHERE z = '1 2 3 4 5 6'");

        // single column, multiple expressions (analyzed, AND)
        assertValid("SELECT * FROM %s WHERE x : '1' AND x : '2'");
        assertWarns("SELECT * FROM %s WHERE x : '1' AND x : '2 3'", 3);
        assertWarns("SELECT * FROM %s WHERE x : '1' AND x : '2 3 4'", 4);
        assertFails("SELECT * FROM %s WHERE x : '1' AND x : '2 3 4 5'", 5);
        assertFails("SELECT * FROM %s WHERE x : '1' AND x : '2 3 4 5 6'", 6);

        // single column, multiple expressions (analyzed, OR)
        assertValid("SELECT * FROM %s WHERE x : '1' OR x : '2'");
        assertWarns("SELECT * FROM %s WHERE x : '1' OR x : '2 3'", 3);
        assertWarns("SELECT * FROM %s WHERE x : '1' OR x : '2 3 4'", 4);
        assertFails("SELECT * FROM %s WHERE x : '1' OR x : '2 3 4 5'", 5);
        assertFails("SELECT * FROM %s WHERE x : '1' OR x : '2 3 4 5 6'", 6);

        // single column, IN (analyzed)
        assertValid("SELECT * FROM %s WHERE x IN ('1', '2')");
        assertValid("SELECT * FROM %s WHERE x IN ('1', '" + "2".repeat(128) + "')");
        assertWarns("SELECT * FROM %s WHERE x IN ('1', '2 3')", 3);
        assertWarns("SELECT * FROM %s WHERE x IN ('1', '2 3 4')", 4);
        assertFails("SELECT * FROM %s WHERE x IN ('1', '2 3 4 5')", 5);

        // single column, != and NOT IN (analyzed)
        assertValid("SELECT * FROM %s WHERE x != '1 2' ALLOW FILTERING");
        assertWarns("SELECT * FROM %s WHERE x != '1 2 3' ALLOW FILTERING", 3);
        assertFails("SELECT * FROM %s WHERE x NOT IN ('1', '2 3 4 5') ALLOW FILTERING", 5);

        // multiple columns (analyzed, AND)
        assertValid("SELECT * FROM %s WHERE x : '1' AND y : '2'");
        assertWarns("SELECT * FROM %s WHERE x : '1' AND y : '2 3'", 3);
        assertWarns("SELECT * FROM %s WHERE x : '1' AND y : '2 3 4'", 4);
        assertFails("SELECT * FROM %s WHERE x : '1' AND y : '2 3 4 5'", 5);
        assertFails("SELECT * FROM %s WHERE x : '1' AND y : '2 3 4 5 6'", 6);

        // multiple columns (analyzed, OR)
        assertValid("SELECT * FROM %s WHERE x : '1' OR y : '2'");
        assertWarns("SELECT * FROM %s WHERE x : '1' OR y : '2 3'", 3);
        assertWarns("SELECT * FROM %s WHERE x : '1' OR y : '2 3 4'", 4);
        assertFails("SELECT * FROM %s WHERE x : '1' OR y : '2 3 4 5'", 5);
        assertFails("SELECT * FROM %s WHERE x : '1' OR y : '2 3 4 5 6'", 6);

        // multiple columns (analyzed and not analyzed, AND)
        assertWarns("SELECT * FROM %s WHERE x : '1' AND y : '2' AND z = '3'", 3);
        assertWarns("SELECT * FROM %s WHERE x : '1' AND y : '2' AND z = '3 3'", 3);
        assertWarns("SELECT * FROM %s WHERE x : '1' AND y : '2 3' AND z = '4'", 4);
        assertWarns("SELECT * FROM %s WHERE x : '1' AND y : '2 3' AND z = '4 4'", 4);
        assertFails("SELECT * FROM %s WHERE x : '1' AND y : '2 3 4' AND z = '5'", 5);
        assertFails("SELECT * FROM %s WHERE x : '1' AND y : '2 3 4' AND z = '5 5'", 5);

        // multiple columns (analyzed and not analyzed, OR)
        assertWarns("SELECT * FROM %s WHERE x : '1' OR y : '2' OR z = '3'", 3);
        assertWarns("SELECT * FROM %s WHERE x : '1' OR y : '2' OR z = '3 3'", 3);
        assertWarns("SELECT * FROM %s WHERE x : '1' OR y : '2 3' OR z = '4'", 4);
        assertWarns("SELECT * FROM %s WHERE x : '1' OR y : '2 3' OR z = '4 4'", 4);
        assertFails("SELECT * FROM %s WHERE x : '1' OR y : '2 3 4' OR z = '5'", 5);
        assertFails("SELECT * FROM %s WHERE x : '1' OR y : '2 3 4' OR z = '5 5'", 5);

        // full partition key restrictions don't count as filters
        assertValid("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND x : '1'");
        assertValid("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND x : '1 2'");
        assertWarns("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND x : '1 2 3'", 3);
        assertWarns("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND x : '1 2 3 4'", 4);
        assertFails("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND x : '1 2 3 4 5'", 5);
        assertFails("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND x : '1 2 3 4 5 6'", 6);

        // partial partition key restrictions do count as filters
        assertValid("SELECT * FROM %s WHERE k1 = 0 AND x : '1' ALLOW FILTERING");
        assertWarns("SELECT * FROM %s WHERE k1 = 0 AND x : '1 2' ALLOW FILTERING", 3);
        assertWarns("SELECT * FROM %s WHERE k1 = 0 AND x : '1 2 3' ALLOW FILTERING", 4);
        assertFails("SELECT * FROM %s WHERE k1 = 0 AND x : '1 2 3 4' ALLOW FILTERING", 5);
        assertFails("SELECT * FROM %s WHERE k1 = 0 AND x : '1 2 3 4 5' ALLOW FILTERING", 6);
        assertValid("SELECT * FROM %s WHERE k2 = 0 AND x : '1' ALLOW FILTERING");
        assertWarns("SELECT * FROM %s WHERE k2 = 0 AND x : '1 2' ALLOW FILTERING", 3);
        assertWarns("SELECT * FROM %s WHERE k2 = 0 AND x : '1 2 3' ALLOW FILTERING", 4);
        assertFails("SELECT * FROM %s WHERE k2 = 0 AND x : '1 2 3 4' ALLOW FILTERING", 5);
        assertFails("SELECT * FROM %s WHERE k2 = 0 AND x : '1 2 3 4 5' ALLOW FILTERING", 6);

        // full primary key restrictions don't count as filters
        assertValid("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c1 = 0 AND x : '1'");
        assertValid("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c1 = 0 AND x : '1 2'");
        assertWarns("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c1 = 0 AND x : '1 2 3'", 3);
        assertWarns("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c1 = 0 AND x : '1 2 3 4'", 4);
        assertFails("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c1 = 0 AND x : '1 2 3 4 5'", 5);
        assertFails("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c1 = 0 AND x : '1 2 3 4 5 6'", 6);
        assertValid("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c1 = 0 AND c2 = 0 AND x : '1'");
        assertValid("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c1 = 0 AND c2 = 0 AND x : '1 2'");
        assertWarns("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c1 = 0 AND c2 = 0 AND x : '1 2 3'", 3);
        assertWarns("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c1 = 0 AND c2 = 0 AND x : '1 2 3 4'", 4);
        assertFails("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c1 = 0 AND c2 = 0 AND x : '1 2 3 4 5'", 5);
        assertFails("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c1 = 0 AND c2 = 0 AND x : '1 2 3 4 5 6'", 6);

        // partial primary key restrictions do count as filters
        assertValid("SELECT * FROM %s WHERE c2 = 0 AND x : '1' ALLOW FILTERING");
        assertWarns("SELECT * FROM %s WHERE c2 = 0 AND x : '1 2' ALLOW FILTERING", 3);
        assertWarns("SELECT * FROM %s WHERE c2 = 0 AND x : '1 2 3' ALLOW FILTERING", 4);
        assertFails("SELECT * FROM %s WHERE c2 = 0 AND x : '1 2 3 4 5' ALLOW FILTERING", 6);
        assertFails("SELECT * FROM %s WHERE c2 = 0 AND x : '1 2 3 4 5 6' ALLOW FILTERING", 7);
        assertValid("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c2 = 0 AND x : '1' ALLOW FILTERING");
        assertWarns("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c2 = 0 AND x : '1 2' ALLOW FILTERING", 3);
        assertWarns("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c2 = 0 AND x : '1 2 3' ALLOW FILTERING", 4);
        assertFails("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c2 = 0 AND x : '1 2 3 4 5' ALLOW FILTERING", 6);
        assertFails("SELECT * FROM %s WHERE k1 = 0 AND k2 = 0 AND c2 = 0 AND x : '1 2 3 4 5 6' ALLOW FILTERING", 7);

        // the conditions of facets count together with the filters
        assertValid("SELECT FACET(QUERIES (x : '1', z = '1')) FROM %s WHERE k1 = 0 AND k2 = 0");
        assertValid("SELECT FACET(z, c1 RANGES (< 1, < 2, < 3, < 4, < 5)) FROM %s WHERE k1 = 0 AND k2 = 0 AND x : '1 2'");
        assertWarns("SELECT FACET(QUERIES (x : '1 2')) FROM %s WHERE k1 = 0 AND k2 = 0 AND y : '3'", 3);
        assertWarns("SELECT FACET(QUERIES (x : '1' OR x : '2'), QUERIES (k1 = 1, z = '1') AS q) FROM %s WHERE k1 = 0 AND k2 = 0", 4);
        assertWarns("SELECT FACET(z) FROM %s WHERE k1 = 0 AND k2 = 0 AND x : '1 2 3'", 3);
        // there is a single warning, also if the filters exceed the threshold by themselves
        assertWarns("SELECT FACET(QUERIES (z = '1')) FROM %s WHERE k1 = 0 AND k2 = 0 AND x : '1 2 3'", 4);
        assertFails("SELECT FACET(QUERIES (x : '1 2 3')) FROM %s WHERE k1 = 0 AND k2 = 0 AND y : '4 5'", 5);

        // without the analyzed indexes
        dropIndex("DROP INDEX %s." + x);
        dropIndex("DROP INDEX %s." + y);
        assertValid("SELECT * FROM %s WHERE x = '1' ALLOW FILTERING");
        assertValid("SELECT * FROM %s WHERE x = '1 2' ALLOW FILTERING");
        assertValid("SELECT * FROM %s WHERE x = '1 2 3' ALLOW FILTERING");
        assertValid("SELECT * FROM %s WHERE x = '1' AND y = '2' ALLOW FILTERING");
        assertValid("SELECT * FROM %s WHERE x = '1 2' AND y = '3 4' ALLOW FILTERING");
        assertValid("SELECT * FROM %s WHERE x = '1 2 3' AND y = '4 5 6' ALLOW FILTERING");
        assertWarns("SELECT * FROM %s WHERE x = '1' AND y = '2' AND z = '3' ALLOW FILTERING", 3);
        assertWarns("SELECT * FROM %s WHERE x = '1 2' AND y = '3 4' AND z = '5 6' ALLOW FILTERING", 3);
        assertWarns("SELECT * FROM %s WHERE x = '1 2 3' AND y = '4 5 6' AND z = '7 8 9' ALLOW FILTERING", 3);
    }

    /**
     * A read that is built by the caller of the statement has the same guardrail.
     */
    @Test
    public void testQueryFiltersWithFacetsOfSuppliedQuery() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, x text, z text)");
        createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex' WITH OPTIONS = { 'index_analyzer': 'standard' }");

        assertWarns(() -> executeWithReadQuery("SELECT FACET(QUERIES (z = '1')) FROM %s WHERE x : '1 2 3' AND k = 1"), 4);
        assertFails(() -> executeWithReadQuery("SELECT FACET(QUERIES (z = '1', z = '2')) FROM %s WHERE x : '1 2 3' AND k = 1"), 5);
    }

    private void executeWithReadQuery(String query)
    {
        SelectStatement statement = (SelectStatement) QueryProcessor.parseStatement(formatQuery(query), userClientState);
        QueryOptions options = QueryOptions.forInternalCalls(Collections.emptyList());
        ReadQuery readQuery = statement.getQuery(options, FBUtilities.nowInSeconds());
        statement.executeWithReadQuery(new QueryState(userClientState), options, readQuery, Dispatcher.RequestTime.forImmediateExecution());
    }

    /**
     * The rows and their facets are two reads with the same filters, but there is a single warning.
     */
    @Test
    public void testQueryFiltersWithFacetsOfRows() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, x text, z text)");
        createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex' WITH OPTIONS = { 'index_analyzer': 'standard' }");
        for (int i = 0; i < 4; i++)
            execute("INSERT INTO %s (k, x) VALUES (?, '1 2 3')", i);

        String query = "SELECT k FROM %s WHERE x : '1 2 3'";
        assertWarns(() -> execute(userClientState, query + " FACET BY z", ConsistencyLevel.ONE), 3);
        assertWarns(() -> execute(userClientState, query + " FACET BY QUERIES (z = '1')", ConsistencyLevel.ONE), 4);
        assertFails(() -> execute(userClientState, query + " FACET BY QUERIES (z = '1', z = '2')", ConsistencyLevel.ONE), 5);

        // later pages don't have facets, so only the filters of their rows count
        ResultMessage.Rows page = (ResultMessage.Rows) execute(userClientState, "SELECT k FROM %s WHERE x : '1'", pageOptions(null));
        PagingState nextPage = page.result.metadata.getPagingState();
        assertNotNull(nextPage);
        assertWarns(() -> execute(userClientState, query + " FACET BY QUERIES (z = '1', z = '2')", pageOptions(nextPage)), 3);
        assertValid(() -> execute(userClientState, "SELECT k FROM %s WHERE x : '1' FACET BY QUERIES (z = '1', z = '2')", pageOptions(nextPage)));
        assertFails(() -> execute(userClientState, "SELECT k FROM %s WHERE x : '1 2 3 4 5' FACET BY QUERIES (z = '1', z = '2')", pageOptions(nextPage)), 5);
    }

    private static QueryOptions pageOptions(PagingState pagingState)
    {
        return QueryOptions.create(ConsistencyLevel.ONE, Collections.emptyList(), false, PageSize.inRows(1), pagingState, null, ProtocolVersion.CURRENT, KEYSPACE);
    }

    @Test
    public void testQueryFiltersWithIndexAndQueryAnalyzers() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");

        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {" +
                    "'index_analyzer': '{\n" +
                    "\t\"tokenizer\":{\"name\":\"ngram\", \"args\":{\"minGramSize\":\"1\", \"maxGramSize\":\"10\"}}," +
                    "\t\"filters\":[{\"name\":\"lowercase\"}]\n" +
                    "}'," +
                    "'query_analyzer': '{\n" +
                    "\t\"tokenizer\":{\"name\":\"whitespace\"},\n" +
                    "\t\"filters\":[{\"name\":\"porterstem\"}]\n" +
                    "}'};");

        // only the query analyzer should be used to calculate the number of filters
        assertValid("SELECT * FROM %s WHERE v : 'abcdef'");
        assertValid("SELECT * FROM %s WHERE v : 'abcdef ghijkl'");
        assertWarns("SELECT * FROM %s WHERE v : 'abcdef ghijkl mnopqr'", 3);
        assertWarns("SELECT * FROM %s WHERE v : 'abcdef ghijkl mnopqr stuvwx'", 4);
        assertFails("SELECT * FROM %s WHERE v : 'abcdef ghijkl mnopqr stuvwx xyz'", 5);
    }

    @Test
    public void testExcludedUsers() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, x text, y text)");

        createIndex("CREATE CUSTOM INDEX ON %s(x) " +
                    "USING 'org.apache.cassandra.index.sai.StorageAttachedIndex' " +
                    "WITH OPTIONS = { 'index_analyzer': 'standard' }");

        createIndex("CREATE CUSTOM INDEX ON %s(y) " +
                    "USING 'org.apache.cassandra.index.sai.StorageAttachedIndex' " +
                    "WITH OPTIONS = { 'index_analyzer': 'standard' }");

        testExcludedUsers(() -> "SELECT * FROM %s WHERE x : '1 2 3'",
                          () -> "SELECT * FROM %s WHERE x : '1 2 3' AND y : '4 5 6'");
    }

    @Test
    public void testDisabledGuardrail() throws Throwable
    {
        DatabaseDescriptor.getRawConfig().query_filters_warn_threshold = -1;
        DatabaseDescriptor.getRawConfig().query_filters_fail_threshold = -1;

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");

        createIndex("CREATE CUSTOM INDEX ON %s(v) " +
                    "USING 'org.apache.cassandra.index.sai.StorageAttachedIndex' " +
                    "WITH OPTIONS = { 'index_analyzer': 'standard' }");

        assertValid("SELECT * FROM %s WHERE v : '1'");
        assertValid("SELECT * FROM %s WHERE v : '1 2 3 4 5 6'");
    }

    @Override
    protected List<String> getWarnings()
    {
        // filtering out the warnings of IN on the analyzed indexes, which serve it as they serve =
        return super.getWarnings().stream()
                    .filter(w -> !w.contains("has analyzed indexes"))
                    .collect(Collectors.toList());
    }

    private void assertWarns(String query, int operations) throws Throwable
    {
        assertWarns(() -> execute(userClientState, query), operations);
    }

    private void assertWarns(CheckedFunction function, int operations) throws Throwable
    {
        assertWarns(function,
                    format("Select query has %s column value filters after analysis, this exceeds the warning threshold of %s.",
                           operations, WARN_THRESHOLD));
    }

    private void assertFails(String query, int operations) throws Throwable
    {
        assertFails(() -> execute(userClientState, query), operations);
    }

    private void assertFails(CheckedFunction function, int operations) throws Throwable
    {
        assertFails(function,
                    format("Select query has %s column value filters after analysis, this exceeds the failure threshold of %s.",
                           operations, FAIL_THRESHOLD));
    }
}
