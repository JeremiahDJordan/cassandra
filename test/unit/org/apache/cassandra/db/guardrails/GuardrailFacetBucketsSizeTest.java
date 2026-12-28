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
package org.apache.cassandra.db.guardrails;

import org.junit.Test;

import org.apache.cassandra.config.DataStorageSpec;

import static java.lang.String.format;
import static org.apache.cassandra.config.DataStorageSpec.DataStorageUnit.BYTES;

/**
 * Tests the guardrail for the memory that the buckets of facets take, {@link Guardrails#facetBucketsSize}.
 */
public class GuardrailFacetBucketsSizeTest extends ThresholdTester
{
    private static final int WARN_THRESHOLD = 2000; // bytes
    private static final int FAIL_THRESHOLD = 10000; // bytes

    public GuardrailFacetBucketsSizeTest()
    {
        super(WARN_THRESHOLD + "B",
              FAIL_THRESHOLD + "B",
              Guardrails.facetBucketsSize,
              Guardrails::setFacetBucketsSizeThreshold,
              Guardrails::getFacetBucketsSizeWarnThreshold,
              Guardrails::getFacetBucketsSizeFailThreshold,
              bytes -> new DataStorageSpec.LongBytesBound(bytes, BYTES).toString(),
              size -> new DataStorageSpec.LongBytesBound(size).toBytes());
    }

    @Test
    public void testNumberOfValues() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, w int, PRIMARY KEY (k, c))");
        for (int i = 0; i < 100; i++)
            execute("INSERT INTO %s (k, c, v, w) VALUES (0, ?, ?, ?)", i, i, i % 10);

        assertValid("SELECT FACET(w) FROM %s WHERE k = 0");
        assertValid("SELECT FACET(v RANGES (< 50, >= 50)) FROM %s WHERE k = 0");
        assertWarnsAt("SELECT FACET(v) FROM %s WHERE k = 0 AND c < 20", 20 * 132);
        // the facets of a query share the threshold, and TOP doesn't change the number of values to count
        assertWarnsAt("SELECT FACET(v TOP 1, c) FROM %s WHERE k = 0 AND c < 10", 20 * 132);
        assertFailsAt("SELECT FACET(v TOP 1) FROM %s WHERE k = 0", 76 * 132);
    }

    @Test
    public void testSizeOfValues() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        execute("INSERT INTO %s (k, v) VALUES (0, ?)", "x".repeat(WARN_THRESHOLD));
        execute("INSERT INTO %s (k, v) VALUES (1, ?)", "y".repeat(FAIL_THRESHOLD));

        assertWarnsAt("SELECT FACET(v) FROM %s WHERE k = 0", WARN_THRESHOLD + 128);
        assertFailsAt("SELECT FACET(v) FROM %s WHERE k = 1", FAIL_THRESHOLD + 128);
    }

    @Test
    public void testExcludedUsers() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        execute("INSERT INTO %s (k, v) VALUES (0, ?)", "x".repeat(FAIL_THRESHOLD));
        testExcludedUsers(() -> "SELECT FACET(v) FROM %s WHERE k = 0");
    }

    private void assertWarnsAt(String query, int size) throws Throwable
    {
        assertWarns(query, message("warning", size, WARN_THRESHOLD));
    }

    private void assertFailsAt(String query, int size) throws Throwable
    {
        assertFails(query, message("failure", size, FAIL_THRESHOLD));
    }

    private String message(String kind, int size, int threshold)
    {
        return format("The facet buckets of a query on table %s.%s take %s bytes, this exceeds the %s threshold of %s bytes. " +
                      "Restrict the query to rows with fewer distinct values.", keyspace(), currentTable(), size, kind, threshold);
    }
}
