/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.cql3;

import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;

/**
 * CASSANDRA-21740: {@link CQLStatement#getPartitionKeyBindVariableIndexes()} must only report bind markers
 * from operators that restrict a partition key column to a value it must equal (EQ, single-value IN),
 * since those are the only bind markers safe for a token-aware client to use for routing. Operators whose
 * bound value is a range bound (slices) must not be reported, since the bound value does not identify the
 * partition being queried.
 */
public class PartitionKeyBindVariableIndexesTest extends CQLTester
{
    @Test
    public void testEqAndInAreReported() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        assertPartitionKeyBindIndexes(new short[]{ 0 }, "SELECT * FROM %s WHERE k = ?");
        assertPartitionKeyBindIndexes(new short[]{ 0 }, "SELECT * FROM %s WHERE k IN (?)");
        assertPartitionKeyBindIndexes(new short[]{ 1 }, "SELECT * FROM %s WHERE k IN (?, ?)");

        createTable("CREATE TABLE %s (a int, b int, v int, PRIMARY KEY ((a, b)))");
        assertPartitionKeyBindIndexes(new short[]{ 0, 1 }, "SELECT * FROM %s WHERE (a, b) IN ((?, ?))");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE (a, b) IN ?");
        assertPartitionKeyBindIndexes(new short[]{ 1, 2 }, "SELECT * FROM %s WHERE a IN (?, ?) AND b = ?");
        // the markers of different tuples aren't a selected key
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE (a, b) IN ((?, 2), (3, ?))");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE (a, b) IN ((?, ?), (?, ?))");
    }

    @Test
    public void testDisjunctionIsNotReported() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex("CREATE INDEX ON %s(k) USING 'sai'");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE k = ? OR v = ?");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE v = ? OR (k = ? AND v = ?)");
        assertPartitionKeyBindIndexes(new short[]{ 1 }, "SELECT * FROM %s WHERE k IN (?, ?) AND v = ?");
        assertPartitionKeyBindIndexes(new short[]{ 0 }, "SELECT * FROM %s WHERE k = ? AND (v = ? OR v = ?)");
    }

    @Test
    public void testAnnOrderingIsNotReported() throws Throwable
    {
        createTable("CREATE TABLE %s (k vector<float, 2> PRIMARY KEY)");
        createIndex("CREATE INDEX ON %s(k) USING 'sai'");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s ORDER BY k ANN OF ? LIMIT 1");
        assertPartitionKeyBindIndexes(new short[]{ 0 }, "SELECT * FROM %s WHERE k = ? ORDER BY k ANN OF ? LIMIT 1");
    }

    @Test
    public void testSlicesAreNotReported() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE k < ? ALLOW FILTERING");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE k <= ? ALLOW FILTERING");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE k > ? ALLOW FILTERING");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE k >= ? ALLOW FILTERING");
    }

    @Test
    public void testTwoSlicesOnSamePartitionKeyColumnAreNotReported() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE k > ? AND k < ? ALLOW FILTERING");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE k >= ? AND k <= ? ALLOW FILTERING");
    }

    @Test
    public void testPartitionKeySliceWithClusteringColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        assertPartitionKeyBindIndexes(new short[]{ 0 }, "SELECT * FROM %s WHERE k = ? AND c > ?");
        assertPartitionKeyBindIndexes(new short[]{ 1 }, "SELECT * FROM %s WHERE c > ? AND k = ? ALLOW FILTERING");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE k > ? ALLOW FILTERING");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE k > ? AND k < ? ALLOW FILTERING");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE k > ? AND c = ? ALLOW FILTERING");
    }

    @Test
    public void testCompositePartitionKeyWithSliceIsNotReported() throws Throwable
    {
        createTable("CREATE TABLE %s (pk1 int, pk2 int, v int, PRIMARY KEY ((pk1, pk2)))");
        assertPartitionKeyBindIndexes(new short[]{ 0, 1 }, "SELECT * FROM %s WHERE pk1 = ? AND pk2 = ?");
        assertPartitionKeyBindIndexes(new short[]{ 1, 0 }, "SELECT * FROM %s WHERE pk2 = ? AND pk1 = ?");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE pk1 = ? AND pk2 > ? ALLOW FILTERING");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE pk1 > ? AND pk2 = ? ALLOW FILTERING");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE pk1 > ? AND pk2 > ? ALLOW FILTERING");
    }

    @Test
    public void testNamedMarkers() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        assertPartitionKeyBindIndexes(new short[]{ 0 }, "SELECT * FROM %s WHERE k = :a");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE k > :a ALLOW FILTERING");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE k > :lo AND k < :hi ALLOW FILTERING");
    }

    @Test
    public void testTokenRestrictionIsNotReported() throws Throwable
    {
        createTable("CREATE TABLE %s (pk1 int, pk2 int, v int, PRIMARY KEY ((pk1, pk2)))");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE token(pk1, pk2) > ?");
        assertPartitionKeyBindIndexes(null, "SELECT * FROM %s WHERE token(pk1, pk2) = ?");
    }

    @Test
    public void testFacetsAreNotReported() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        assertPartitionKeyBindIndexes(null, "SELECT FACET(QUERIES (k = ?)) FROM %s");
        assertPartitionKeyBindIndexes(null, "SELECT FACET(k RANGES (< ?)) FROM %s");
        assertPartitionKeyBindIndexes(new short[]{ 2 }, "SELECT FACET(k RANGES (< ?), QUERIES (k = ?)) FROM %s WHERE k = ?");
    }

    @Test
    public void testModificationStatements() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        assertPartitionKeyBindIndexes(new short[]{ 1 }, "UPDATE %s SET v = ? WHERE k = ? AND c = ?");
        assertPartitionKeyBindIndexes(new short[]{ 0 }, "DELETE FROM %s WHERE k = ? AND c > ?");
        assertPartitionKeyBindIndexes(new short[]{ 0 }, "INSERT INTO %s (k, c, v) VALUES (?, ?, ?)");
    }

    private void assertPartitionKeyBindIndexes(short[] expected, String query) throws Throwable
    {
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(formatQuery(query));
        assertArrayEquals(expected, prepared.statement.getPartitionKeyBindVariableIndexes());
    }
}
