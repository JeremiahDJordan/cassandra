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

package org.apache.cassandra.index.internal;

import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.schema.KeyspaceParams;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * A legacy index query that fails while it reads a base partition closes the base read.
 */
@RunWith(BMUnitRunner.class)
@BMRule(name = "fail isStale",
        targetClass = "^org.apache.cassandra.index.internal.CassandraIndex",
        targetMethod = "isStale",
        action = "throw new java.lang.RuntimeException(\"injected isStale failure\")")
public class CassandraIndexSearcherBytemanTest extends CQLTester
{
    @Test
    public void testIndexOnStaticColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, c int, s int static, v int, PRIMARY KEY(pk, c))");
        createIndex("CREATE INDEX ON %s (s) USING 'legacy_local_table'");
        execute("INSERT INTO %s (pk, c, s, v) VALUES (?, ?, ?, ?)", 1, 1, 9, 1);

        assertBaseReadClosedOnFailure(getCurrentColumnFamilyStore(), "SELECT * FROM %s WHERE s = ?", 9);
    }

    @Test
    public void testIndexOnListValues() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, c int, l list<int>, PRIMARY KEY(pk, c))");
        createIndex("CREATE INDEX ON %s (l) USING 'legacy_local_table'");
        execute("INSERT INTO %s (pk, c, l) VALUES (?, ?, ?)", 1, 1, list(9));

        // the base read has one source, a memtable
        assertBaseReadClosedOnFailure(getCurrentColumnFamilyStore(), "SELECT * FROM %s WHERE l CONTAINS ?", 9);

        // the base read merges a memtable and an sstable
        flush();
        execute("UPDATE %s SET l = l + ? WHERE pk = ? AND c = ?", list(10), 1, 1);
        assertBaseReadClosedOnFailure(getCurrentColumnFamilyStore(), "SELECT * FROM %s WHERE l CONTAINS ?", 9);
    }

    @Test
    public void testKeysIndex() throws Throwable
    {
        // CQL can't create a KEYS index
        String keyspace = createKeyspaceName();
        SchemaLoader.createKeyspace(keyspace, KeyspaceParams.simple(1), SchemaLoader.keysIndexCFMD(keyspace, "keys_index", true));
        execute(String.format("INSERT INTO %s.keys_index (key, birthdate) VALUES (?, ?)", keyspace), "k0", 1L);

        assertBaseReadClosedOnFailure(Keyspace.open(keyspace).getColumnFamilyStore("keys_index"),
                                      String.format("SELECT * FROM %s.keys_index WHERE birthdate = ?", keyspace),
                                      1L);
    }

    // the base read is counted in SSTablesPerReadHistogram when it is closed
    private void assertBaseReadClosedOnFailure(ColumnFamilyStore cfs, String query, Object... values)
    {
        long reads = cfs.metric.sstablesPerReadHistogram.cf.getCount();
        assertThatThrownBy(() -> execute(query, values)).hasStackTraceContaining("injected isStale failure");
        assertEquals(reads + 1, cfs.metric.sstablesPerReadHistogram.cf.getCount());
    }
}
