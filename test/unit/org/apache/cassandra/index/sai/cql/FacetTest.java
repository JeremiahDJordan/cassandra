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

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;

/**
 * Tests the counts of facets of rows that SAI indexes select.
 */
@RunWith(Parameterized.class)
public class FacetTest extends SAITester
{
    @Parameterized.Parameter
    public Version version;

    @Parameterized.Parameters(name = "version={0}")
    public static List<Object[]> data()
    {
        return Arrays.asList(new Object[]{ Version.GA }, new Object[]{ Version.JA });
    }

    private StorageCompatibilityMode savedMode;

    @Before
    public void setVersion()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(version);
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    @Test
    public void testUpdatesAcrossMemtablesAndSSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, category text, brand text, price int, tags list<text>, PRIMARY KEY (k, c))");
        disableCompaction();
        for (String column : new String[]{ "category", "brand", "price", "tags" })
            createSAIIndex(column, null);

        for (int i = 0; i < 100; i++)
            execute("INSERT INTO %s (k, c, category, brand, price, tags) VALUES (?, ?, ?, 'acme', ?, ['x', 'x'])", i % 5, i, i % 2 == 0 ? "book" : "toy", i);
        flush();
        // the newer values and deletions are in other sstables than the rows, and in the memtable
        for (int i = 0; i < 10; i++)
            execute("UPDATE %s SET brand = 'beta', tags = tags + ['y'] WHERE k = ? AND c = ?", i % 5, i);
        execute("DELETE brand, tags FROM %s WHERE k = 0 AND c = 20");
        flush();
        execute("UPDATE %s SET category = 'toy' WHERE k = 2 AND c = 2");
        execute("DELETE FROM %s WHERE k = 4 AND c = 4");
        execute("DELETE FROM %s WHERE k = 1 AND c >= 50");

        Runnable check = () -> {
            // even c without 2, 4 and 56, 66, 76, 86, 96, which the range deletion covers
            assertRows(execute("SELECT FACET(brand, tags, price RANGES (< 10, >= 10 AND < 50, >= 50), QUERIES (brand = 'beta', tags CONTAINS 'y' AND price > 5)) FROM %s WHERE category = 'book'"),
                       row("brand", "acme", 39L), row("brand", "beta", 3L), row("brand", null, 1L),
                       row("tags", "x", 42L), row("tags", "y", 3L), row("tags", null, 1L),
                       row("price", ">= 10 AND < 50", 20L), row("price", ">= 50", 20L), row("price", "< 10", 3L),
                       row("queries", "brand = 'beta'", 3L), row("queries", "tags CONTAINS 'y' AND price > 5", 2L));
            assertRows(execute("SELECT FACET(category) FROM %s WHERE price < 10"), row("category", "toy", 6L), row("category", "book", 3L));
            assertRows(execute("SELECT FACET(category) FROM %s WHERE brand = 'beta' AND price >= 5 OR brand = 'none'"),
                       row("category", "toy", 3L), row("category", "book", 2L));
        };
        check.run();
        flush();
        check.run();
        FormatJAParityTest.compactWithMode(this, savedMode);
        check.run();
    }

    @Test
    public void testManyValues() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, category text, sku text, PRIMARY KEY (k, c))");
        createSAIIndex("category", null);
        createSAIIndex("sku", null);
        int values = 3000;
        for (int i = 0; i < values; i++)
        {
            execute("INSERT INTO %s (k, c, category, sku) VALUES (?, ?, 'a', ?)", i % 10, i, String.format("sku%05d", i));
            if (i == values / 2)
                flush();
        }
        execute("INSERT INTO %s (k, c, category, sku) VALUES (100, 0, 'a', 'sku01234')");
        execute("INSERT INTO %s (k, c, category, sku) VALUES (100, 1, 'b', 'sku01234')");

        beforeAndAfterFlush(() -> {
            assertEquals(values, execute("SELECT FACET(sku) FROM %s WHERE category = 'a'").size());
            assertRows(execute("SELECT FACET(sku TOP 2) FROM %s WHERE category = 'a'"), row("sku", "sku01234", 2L), row("sku", "sku00000", 1L));
        });
    }

    /**
     * An ordering doesn't change the facets, except BM25, which selects the rows with all of its terms.
     */
    @Test
    public void testFacetsOfOrderedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, brand text, price int, v vector<float, 2>)");
        createSAIIndex("body", "{'index_analyzer': 'standard'}");
        createSAIIndex("price", null);
        createSAIIndex("v", null);
        for (int i = 0; i < 20; i++)
            execute("INSERT INTO %s (k, body, brand, price, v) VALUES (?, ?, ?, ?, ?)",
                    i, i % 4 == 0 ? "red shoes" : i % 4 == 1 ? "blue shoes" : "red hat", i % 2 == 0 ? "acme" : "beta", i, vector(1f, (float) i));

        beforeAndAfterFlush(() -> {
            assertFacets("SELECT k FROM %s ORDER BY body BM25 OF 'red shoes' LIMIT 2 FACET BY brand",
                         2, "{\"brand\": [{\"value\": \"acme\", \"count\": 5}]}");
            assertFacets("SELECT k FROM %s WHERE price >= 10 ORDER BY body BM25 OF 'red' LIMIT 2 FACET BY brand",
                         2, "{\"brand\": [{\"value\": \"acme\", \"count\": 5}, {\"value\": \"beta\", \"count\": 3}]}");
            assertFacets("SELECT k FROM %s WHERE price >= 10 ORDER BY v ANN OF [1, 0] LIMIT 3 FACET BY brand WITH ann_options = {'rerank_k': 10}",
                         3, "{\"brand\": [{\"value\": \"acme\", \"count\": 5}, {\"value\": \"beta\", \"count\": 5}]}");
            // the terms that BM25 searches and the IN both select rows
            assertFacets("SELECT k FROM %s WHERE body IN ('red shoes', 'red hat') ORDER BY body BM25 OF 'shoes' LIMIT 2 FACET BY brand",
                         2, "{\"brand\": [{\"value\": \"acme\", \"count\": 5}]}");
            assertFacets("SELECT k FROM %s WHERE body IN ? ORDER BY body BM25 OF ? LIMIT 2 FACET BY brand",
                         2, "{\"brand\": [{\"value\": \"acme\", \"count\": 5}, {\"value\": \"beta\", \"count\": 5}]}",
                         ListType.getInstance(UTF8Type.instance, false).decompose(Arrays.asList("red shoes", "blue shoes")),
                         UTF8Type.instance.decompose("shoes"));
            assertRowCount(execute("SELECT k FROM %s WHERE body IN ('red shoes', 'red hat') AND body : 'shoes'"), 5);
            assertRowCount(execute("SELECT k FROM %s WHERE body : 'shoes' AND body IN ('red shoes', 'red hat') AND body : 'red'"), 5);

            assertFacets("SELECT k FROM %s ORDER BY price DESC LIMIT 3 FACET BY price RANGES (>= 15)",
                         3, "{\"price\": [{\"value\": \">= 15\", \"count\": 5}]}");
        });
    }

    /**
     * An included index can choose what the restrictions mean, so the facets have to use the same as the rows.
     */
    @Test
    public void testIncludedIndexes() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, brand text, v vector<float, 2>)");
        String terms = createSAIIndex("body", "{'index_analyzer': 'standard'}");
        String values = createSAIIndex("body", null);
        String vectors = createSAIIndex("v", null);
        execute("INSERT INTO %s (k, body, brand, v) VALUES (1, 'red', 'acme', [1, 1])");
        execute("INSERT INTO %s (k, body, brand, v) VALUES (2, 'red shoes', 'acme', [1, 2])");
        execute("INSERT INTO %s (k, body, brand, v) VALUES (3, 'blue shoes', 'beta', [1, 3])");

        beforeAndAfterFlush(() -> {
            assertFacets("SELECT k FROM %s WHERE body = 'red' LIMIT 10 FACET BY brand WITH included_indexes = {" + terms + '}',
                         2, "{\"brand\": [{\"value\": \"acme\", \"count\": 2}]}");
            assertFacets("SELECT k FROM %s WHERE body = 'red' LIMIT 10 FACET BY brand WITH included_indexes = {" + values + '}',
                         1, "{\"brand\": [{\"value\": \"acme\", \"count\": 1}]}");
            assertFacets("SELECT k FROM %s WHERE body : 'shoes' ORDER BY v ANN OF [1, 0] LIMIT 1 FACET BY brand WITH included_indexes = {" + vectors + '}',
                         1, "{\"brand\": [{\"value\": \"acme\", \"count\": 1}, {\"value\": \"beta\", \"count\": 1}]}");
        });
    }

    /**
     * Uses the client of the server, as the driver can't read a response with both warnings and a custom payload.
     */
    private void assertFacets(String query, int rows, String expected, ByteBuffer... values) throws Throwable
    {
        requireNetwork();
        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            ResultMessage<?> response = client.execute(formatQuery(query), Arrays.asList(values), ConsistencyLevel.ONE);
            assertEquals(rows, ((ResultMessage.Rows) response).result.size());
            assertEquals(expected, UTF8Type.instance.compose(response.getCustomPayload().get("facets")));
        }
    }

    @Test
    public void testAnalyzedColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, brand text)");
        createSAIIndex("body", "{'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k, body, brand) VALUES (1, 'Red shoes', 'acme')");
        execute("INSERT INTO %s (k, body, brand) VALUES (2, 'red hat', 'beta')");
        execute("INSERT INTO %s (k, body, brand) VALUES (3, 'blue shoes', 'acme')");
        execute("INSERT INTO %s (k, brand) VALUES (4, 'acme')");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT FACET(brand) FROM %s WHERE body : 'red'"), row("brand", "acme", 1L), row("brand", "beta", 1L));
            // the values of an analyzed column are those of the rows, not its terms
            assertRows(execute("SELECT FACET(body, QUERIES (body : 'shoes', body : 'blue shoes')) FROM %s"),
                       row("body", "Red shoes", 1L), row("body", "blue shoes", 1L), row("body", "red hat", 1L), row("body", null, 1L),
                       row("queries", "body : 'shoes'", 2L), row("queries", "body : 'blue shoes'", 1L));
        });

        assertInvalidMessage("The condition brand TOKEN_LIKE 'a%' in a facet needs an index that supports it",
                             "SELECT FACET(QUERIES (brand TOKEN_LIKE 'a%%')) FROM %s");
        assertInvalidMessage("The condition NORMALIZED(brand) > 'a' in a facet needs an index that supports it",
                             "SELECT FACET(QUERIES (NORMALIZED(brand) > 'a')) FROM %s");
    }
}
