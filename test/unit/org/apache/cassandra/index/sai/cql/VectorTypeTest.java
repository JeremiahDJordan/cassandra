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

package org.apache.cassandra.index.sai.cql;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.v1.vector.OnHeapGraph;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.service.ClientWarn;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class VectorTypeTest extends VectorTester
{
    private static final IPartitioner partitioner = Murmur3Partitioner.instance;

    @Test
    public void testOrderOfJsonWildcard()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val vector<float, 2>)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, val) VALUES (0, [0.0, 1.0])");
        execute("INSERT INTO %s (pk, val) VALUES (1, [1.0, 0.0])");
        execute("INSERT INTO %s (pk, val) VALUES (2, [1.0, 1.0])");

        assertRows(execute("SELECT JSON * FROM %s ORDER BY val ANN OF [1.0, 0.1] LIMIT 3"),
                   row("{\"pk\": 1, \"val\": [1.0, 0.0]}"),
                   row("{\"pk\": 2, \"val\": [1.0, 1.0]}"),
                   row("{\"pk\": 0, \"val\": [0.0, 1.0]}"));
    }

    @Test
    public void endToEndTest()
    {
        createTable("CREATE TABLE %s (pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, str_val, val) VALUES (0, 'A', [1.0, 2.0, 3.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (1, 'B', [2.0, 3.0, 4.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (2, 'C', [3.0, 4.0, 5.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (3, 'D', [4.0, 5.0, 6.0])");

        UntypedResultSet result = execute("SELECT * FROM %s ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 3");
        assertThat(result).hasSize(3);

        flush();
        result = execute("SELECT * FROM %s ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 3");
        assertThat(result).hasSize(3);

        execute("INSERT INTO %s (pk, str_val, val) VALUES (4, 'E', [5.0, 2.0, 3.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (5, 'F', [6.0, 3.0, 4.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (6, 'G', [7.0, 4.0, 5.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (7, 'H', [8.0, 5.0, 6.0])");

        flush();
        compact();

        result = execute("SELECT * FROM %s ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 5");
        assertThat(result).hasSize(5);

        // some data that only lives in memtable
        execute("INSERT INTO %s (pk, str_val, val) VALUES (8, 'I', [9.0, 5.0, 6.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (9, 'J', [10.0, 6.0, 7.0])");
        result = execute("SELECT * FROM %s ORDER BY val ann of [9.5, 5.5, 6.5] LIMIT 5");
        assertContainsInt(result, "pk", 8);
        assertContainsInt(result, "pk", 9);

        // data from sstables
        result = execute("SELECT * FROM %s ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 2");
        assertContainsInt(result, "pk", 1);
        assertContainsInt(result, "pk", 2);
    }

    @Test
    public void warningIsIssuedOnIndexCreation()
    {
        ClientWarn.instance.captureWarnings();
        createTable("CREATE TABLE %s (pk int, val vector<float, 3>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        List<String> warnings = ClientWarn.instance.getWarnings();

        assertTrue(warnings.size() > 0);
        assertEquals(StorageAttachedIndex.VECTOR_USAGE_WARNING, warnings.get(0));
    }

    @Test
    public void createIndexAfterInsertTest()
    {
        createTable("CREATE TABLE %s (pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))");

        execute("INSERT INTO %s (pk, str_val, val) VALUES (0, 'A', [1.0, 2.0, 3.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (1, 'B', [2.0, 3.0, 4.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (2, 'C', [3.0, 4.0, 5.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (3, 'D', [4.0, 5.0, 6.0])");

        flush();
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        UntypedResultSet result = execute("SELECT * FROM %s ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 3");
        assertThat(result).hasSize(3);
    }

    public static void assertContainsInt(UntypedResultSet result, String columnName, int columnValue)
    {
        for (UntypedResultSet.Row row : result)
        {
            if (row.has(columnName))
            {
                int value = row.getInt(columnName);
                if (value == columnValue)
                {
                    return;
                }
            }
        }
        throw new AssertionError("Result set does not contain a row with " + columnName + " = " + columnValue);
    }

    @Test
    public void testTwoPredicates()
    {
        createTable("CREATE TABLE %s (pk int, b boolean, v vector<float, 3>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, b, v) VALUES (0, true, [1.0, 2.0, 3.0])");
        execute("INSERT INTO %s (pk, b, v) VALUES (1, true, [2.0, 3.0, 4.0])");
        execute("INSERT INTO %s (pk, b, v) VALUES (2, false, [3.0, 4.0, 5.0])");

        // the vector given is closest to row 2, but we exclude that row because b=false
        var result = execute("SELECT * FROM %s WHERE b=true ORDER BY v ANN OF [3.1, 4.1, 5.1] LIMIT 2");
        // VSTODO assert specific row keys
        assertThat(result).hasSize(2);

        flush();
        compact();

        result = execute("SELECT * FROM %s WHERE b=true ORDER BY v ANN OF [3.1, 4.1, 5.1] LIMIT 2");
        assertThat(result).hasSize(2);
    }

    @Test
    public void testTwoPredicatesManyRows()
    {
        createTable("CREATE TABLE %s (pk int, b boolean, v vector<float, 3>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        for (int i = 0; i < 100; i++)
            execute("INSERT INTO %s (pk, b, v) VALUES (?, true, ?)",
                    i, vector((float) i, (float) (i + 1), (float) (i + 2)));

        var result = execute("SELECT * FROM %s WHERE b=true ORDER BY v ANN OF [3.1, 4.1, 5.1] LIMIT 2");
        assertThat(result).hasSize(2);

        flush();
        compact();

        result = execute("SELECT * FROM %s WHERE b=true ORDER BY v ANN OF [3.1, 4.1, 5.1] LIMIT 2");
        assertThat(result).hasSize(2);
    }

    @Test
    public void testThreePredicates()
    {
        createTable("CREATE TABLE %s (pk int, b boolean, v vector<float, 3>, str text, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(str) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, b, v, str) VALUES (0, true, [1.0, 2.0, 3.0], 'A')");
        execute("INSERT INTO %s (pk, b, v, str) VALUES (1, true, [2.0, 3.0, 4.0], 'B')");
        execute("INSERT INTO %s (pk, b, v, str) VALUES (2, false, [3.0, 4.0, 5.0], 'C')");

        // the vector given is closest to row 2, but we exclude that row because b=false and str!='B'
        var result = execute("SELECT * FROM %s WHERE b=true AND str='B' ORDER BY v ANN OF [3.1, 4.1, 5.1] LIMIT 2");
        // VSTODO assert specific row keys
        assertThat(result).hasSize(1);

        flush();
        compact();

        result = execute("SELECT * FROM %s WHERE b=true AND str='B' ORDER BY v ANN OF [3.1, 4.1, 5.1] LIMIT 2");
        assertThat(result).hasSize(1);
    }

    @Test
    public void testSameVectorMultipleRows()
    {
        createTable("CREATE TABLE %s (pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, str_val, val) VALUES (0, 'A', [1.0, 2.0, 3.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (1, 'A', [1.0, 2.0, 3.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (2, 'A', [1.0, 2.0, 3.0])");

        var result = execute("SELECT * FROM %s ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 3");
        assertThat(result).hasSize(3);

        flush();
        compact();

        result = execute("SELECT * FROM %s ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 3");
        assertThat(result).hasSize(3);
    }

    @Test
    public void testQueryEmptyTable()
    {
        createTable("CREATE TABLE %s (pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        var result = execute("SELECT * FROM %s ORDER BY val ANN OF [2.5, 3.5, 4.5] LIMIT 1");
        assertThat(result).hasSize(0);
    }

    @Test
    public void testQueryTableWithNulls()
    {
        createTable("CREATE TABLE %s (pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, str_val, val) VALUES (0, 'A', null)");
        var result = execute("SELECT * FROM %s ORDER BY val ANN OF [2.5, 3.5, 4.5] LIMIT 1");
        assertThat(result).hasSize(0);

        execute("INSERT INTO %s (pk, str_val, val) VALUES (1, 'B', [4.0, 5.0, 6.0])");
        result = execute("SELECT pk FROM %s ORDER BY val ANN OF [2.5, 3.5, 4.5] LIMIT 1");
        assertRows(result, row(1));
    }

    @Test
    public void testLimitLessThanInsertedRowCount()
    {
        createTable("CREATE TABLE %s (pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        // Insert more rows than the query limit
        execute("INSERT INTO %s (pk, str_val, val) VALUES (0, 'A', [1.0, 2.0, 3.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (1, 'B', [4.0, 5.0, 6.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (2, 'C', [7.0, 8.0, 9.0])");

        // Query with limit less than inserted row count
        var result = execute("SELECT * FROM %s ORDER BY val ANN OF [2.5, 3.5, 4.5] LIMIT 2");
        assertThat(result).hasSize(2);
    }

    @Test
    public void testQueryMoreRowsThanInserted()
    {
        createTable("CREATE TABLE %s (pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, str_val, val) VALUES (0, 'A', [1.0, 2.0, 3.0])");

        var result = execute("SELECT * FROM %s ORDER BY val ANN OF [2.5, 3.5, 4.5] LIMIT 2");
        assertThat(result).hasSize(1);
    }

    @Test
    public void changingOptionsTest()
    {
        createTable("CREATE TABLE %s (pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))");
        if (CassandraRelevantProperties.SAI_VECTOR_ALLOW_CUSTOM_PARAMETERS.getBoolean())
        {
            createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                        "{'maximum_node_connections' : 10, 'construction_beam_width' : 200, 'similarity_function' : 'euclidean' }");
        }
        else
        {
            assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                                                 "{'maximum_node_connections' : 10, 'construction_beam_width' : 200, 'similarity_function' : 'euclidean' }"))
            .isInstanceOf(InvalidRequestException.class);
            return;
        }

        execute("INSERT INTO %s (pk, str_val, val) VALUES (0, 'A', [1.0, 2.0, 3.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (1, 'B', [2.0, 3.0, 4.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (2, 'C', [3.0, 4.0, 5.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (3, 'D', [4.0, 5.0, 6.0])");

        UntypedResultSet result = execute("SELECT * FROM %s ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 3");
        assertThat(result).hasSize(3);

        flush();
        result = execute("SELECT * FROM %s ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 3");
        assertThat(result).hasSize(3);

        execute("INSERT INTO %s (pk, str_val, val) VALUES (4, 'E', [5.0, 2.0, 3.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (5, 'F', [6.0, 3.0, 4.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (6, 'G', [7.0, 4.0, 5.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (7, 'H', [8.0, 5.0, 6.0])");

        flush();
        compact();

        result = execute("SELECT * FROM %s ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 5");
        assertThat(result).hasSize(5);
    }

    @Test
    public void bindVariablesTest()
    {
        createTable("CREATE TABLE %s (pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, str_val, val) VALUES (0, 'A', ?)", vector(1.0f, 2.0f ,3.0f));
        execute("INSERT INTO %s (pk, str_val, val) VALUES (1, 'B', ?)", vector(2.0f ,3.0f, 4.0f));
        execute("INSERT INTO %s (pk, str_val, val) VALUES (2, 'C', ?)", vector(3.0f, 4.0f, 5.0f));
        execute("INSERT INTO %s (pk, str_val, val) VALUES (3, 'D', ?)", vector(4.0f, 5.0f, 6.0f));

        UntypedResultSet result = execute("SELECT * FROM %s ORDER BY val ann of ? LIMIT 3", vector(2.5f, 3.5f, 4.5f));
        assertThat(result).hasSize(3);
    }

    @Test
    public void intersectedSearcherTest()
    {
        // check that we correctly get back the two rows with str_val=B even when those are not
        // the closest rows to the query vector
        createTable("CREATE TABLE %s (pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(str_val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, str_val, val) VALUES (0, 'A', ?)", vector(1.0f, 2.0f ,3.0f));
        execute("INSERT INTO %s (pk, str_val, val) VALUES (1, 'B', ?)", vector(2.0f ,3.0f, 4.0f));
        execute("INSERT INTO %s (pk, str_val, val) VALUES (2, 'C', ?)", vector(3.0f, 4.0f, 5.0f));
        execute("INSERT INTO %s (pk, str_val, val) VALUES (3, 'B', ?)", vector(4.0f, 5.0f, 6.0f));
        execute("INSERT INTO %s (pk, str_val, val) VALUES (4, 'E', ?)", vector(5.0f, 6.0f, 7.0f));

        UntypedResultSet result = execute("SELECT * FROM %s WHERE str_val = 'B' ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 2");
        assertThat(result).hasSize(2);

        flush();
        result = execute("SELECT * FROM %s WHERE str_val = 'B' ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 2");
        assertThat(result).hasSize(2);
    }

    @Test
    public void nullVectorTest()
    {
        createTable("CREATE TABLE %s (pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(str_val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, str_val, val) VALUES (0, 'A', ?)", vector(1.0f, 2.0f ,3.0f));
        execute("INSERT INTO %s (pk, str_val) VALUES (1, 'B')"); // no vector
        execute("INSERT INTO %s (pk, str_val, val) VALUES (2, 'C', ?)", vector(3.0f, 4.0f, 5.0f));
        execute("INSERT INTO %s (pk, str_val) VALUES (3, 'D')"); // no vector
        execute("INSERT INTO %s (pk, str_val, val) VALUES (4, 'E', ?)", vector(5.0f, 6.0f, 7.0f));

        UntypedResultSet result = execute("SELECT * FROM %s WHERE str_val = 'B' ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 2");
        assertThat(result).hasSize(0);

        result = execute("SELECT * FROM %s WHERE str_val = 'A' ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 2");
        assertThat(result).hasSize(1);

        flush();

        result = execute("SELECT * FROM %s WHERE str_val = 'B' ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 2");
        assertThat(result).hasSize(0);

        result = execute("SELECT * FROM %s WHERE str_val = 'A' ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 2");
        assertThat(result).hasSize(1);
    }

    @Test
    public void lwtTest()
    {
        createTable("CREATE TABLE %s (p int, c int, v text, vec vector<float, 2>, PRIMARY KEY(p, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (p, c, v) VALUES (?, ?, ?)", 0, 0, "test");
        execute("INSERT INTO %s (p, c, v) VALUES (?, ?, ?)", 0, 1, "00112233445566");

        execute("UPDATE %s SET v='00112233', vec=[0.9, 0.7] WHERE p = 0 AND c = 0 IF v = 'test'");

        UntypedResultSet result = execute("SELECT * FROM %s ORDER BY vec ANN OF [0.1, 0.9] LIMIT 100");

        assertThat(result).hasSize(1);
    }

    @Test
    public void twoVectorFieldsTest()
    {
        createTable("CREATE TABLE %s (pk int, v2 vector<float, 2>, v3 vector<float, 3>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(v2) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v3) USING 'StorageAttachedIndex'");
    }

    @Test
    public void primaryKeySearchTest()
    {
        createTable("CREATE TABLE %s (pk int, val vector<float, 3>, i int, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        var N = 5;
        for (int i = 0; i < N; i++)
            execute("INSERT INTO %s (pk, val) VALUES (?, ?)", i, vector(1.0f + i, 2.0f + i, 3.0f + i));

        for (int i = 0; i < N; i++)
        {
            UntypedResultSet result = execute("SELECT pk FROM %s WHERE pk = ? ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 2", i);
            assertThat(result).hasSize(1);
            assertRows(result, row(i));
        }

        flush();
        for (int i = 0; i < N; i++)
        {
            UntypedResultSet result = execute("SELECT pk FROM %s WHERE pk = ? ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 2", i);
            assertThat(result).hasSize(1);
            assertRows(result, row(i));
        }
    }

    @Test
    public void partitionKeySearchTest()
    {
        createTable("CREATE TABLE %s (partition int, row int, val vector<float, 2>, PRIMARY KEY(partition, row))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

        var nPartitions = 5;
        var rowsPerPartition = 10;
        Map<Integer, List<float[]>> vectorsByPartition = new HashMap<>();

        for (int i = 1; i <= nPartitions; i++)
        {
            for (int j = 1; j <= rowsPerPartition; j++)
            {
                logger.debug("Inserting partition {} row {}: [{}, {}]", i, j, i, j);
                execute("INSERT INTO %s (partition, row, val) VALUES (?, ?, ?)", i, j, vector((float) i, (float) j));
                float[] vector = {(float) i, (float) j};
                vectorsByPartition.computeIfAbsent(i, k -> new ArrayList<>()).add(vector);
            }
        }

        var queryVector = vector(new float[] { 1.5f, 1.5f });
        for (int i = 1; i <= nPartitions; i++)
        {
            UntypedResultSet result = execute("SELECT partition, row FROM %s WHERE partition = ? ORDER BY val ann of ? LIMIT 2", i, queryVector);
            assertThat(result).hasSize(2);
            assertRowsIgnoringOrder(result,
                                    row(i, 1),
                                    row(i, 2));
        }

        flush();
        for (int i = 1; i <= nPartitions; i++)
        {
            UntypedResultSet result = execute("SELECT partition, row FROM %s WHERE partition = ? ORDER BY val ann of ? LIMIT 2", i, queryVector);
            assertThat(result).hasSize(2);
            assertRowsIgnoringOrder(result,
                                    row(i, 1),
                                    row(i, 2));
        }
    }

    @Test
    public void clusteringKeyIndexTest()
    {
        createTable("CREATE TABLE %s (pk int, ck vector<float, 2>, PRIMARY KEY(pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, ck) VALUES (1, [1.0, 2.0])");

        assertRows(execute("SELECT * FROM %s ORDER BY ck ANN OF [1.0, 2.0] LIMIT 1"), row(1, vector(1.0F, 2.0F)));
    }

    @Test
    public void descendingClusteringKeyIndexTest() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck vector<float, 2>, PRIMARY KEY(pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        execute("INSERT INTO %s (pk, ck) VALUES (1, [1.0, 2.0])");
        execute("INSERT INTO %s (pk, ck) VALUES (1, [2.0, 1.0])");
        flush();

        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, ck) VALUES (1, [1.0, 1.0])");
        execute("INSERT INTO %s (pk, ck) VALUES (2, [-1.0, -2.0])");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT * FROM %s ORDER BY ck ANN OF [1.0, 2.0] LIMIT 4"),
                       row(1, vector(1.0F, 2.0F)),
                       row(1, vector(1.0F, 1.0F)),
                       row(1, vector(2.0F, 1.0F)),
                       row(2, vector(-1.0F, -2.0F)));
            assertRows(execute("SELECT * FROM %s WHERE pk = 1 ORDER BY ck ANN OF [-2.0, -1.0] LIMIT 1"), row(1, vector(1.0F, 2.0F)));
            assertRows(execute("SELECT * FROM %s WHERE pk = 1 AND ck = [2.0, 1.0]"), row(1, vector(2.0F, 1.0F)));
        });
    }

    @Test
    public void legacyIndexesOnRestrictedColumnsTest() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, val vector<float, 2>, c int, d int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(val) USING 'sai'");
        createIndex("CREATE INDEX ON %s(c) USING 'sai'");
        createIndex("CREATE INDEX ON %s(c) USING 'legacy_local_table'");
        String legacyIndex = createIndex("CREATE INDEX ON %s(d) USING 'legacy_local_table'");
        createIndex("CREATE INDEX ON %s(ck) USING 'legacy_local_table'");

        execute("INSERT INTO %s (pk, ck, val, c, d) VALUES (1, 1, [1.0, 2.0], 1, 1)");
        execute("INSERT INTO %s (pk, ck, val, c, d) VALUES (1, 2, [2.0, 1.0], 1, 2)");
        execute("INSERT INTO %s (pk, ck, val, c, d) VALUES (2, 3, [2.0, 1.1], 2, 2)");

        // the nearest row, (2, 3), doesn't match
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk, ck FROM %s WHERE c = 1 ORDER BY val ANN OF [2.0, 1.1] LIMIT 1"), row(1, 2));
            assertRows(execute("SELECT pk, ck FROM %s WHERE d = 1 ORDER BY val ANN OF [2.0, 1.1] LIMIT 1 ALLOW FILTERING"), row(1, 1));
            assertRows(execute("SELECT pk, ck FROM %s WHERE c = 1 AND d = 1 ORDER BY val ANN OF [2.0, 1.1] LIMIT 1 ALLOW FILTERING"), row(1, 1));
            assertRows(execute("SELECT pk, ck FROM %s WHERE token(pk) >= token(1) AND ck = 1 ORDER BY val ANN OF [2.0, 1.1] LIMIT 1 ALLOW FILTERING"), row(1, 1));
            // the plan of the vector index can't use the included legacy index
            assertInvalidThrowMessage(IndexHints.NON_INCLUDABLE_INDEXES_ERROR, InvalidRequestException.class,
                                      "SELECT pk, ck FROM %s WHERE d = 1 ORDER BY val ANN OF [2.0, 1.1] LIMIT 1 ALLOW FILTERING WITH included_indexes = {" + legacyIndex + '}');
        });
    }

    @Test
    public void rangeSearchTest() throws Throwable
    {
        createTable("CREATE TABLE %s (partition int, val vector<float, 2>, PRIMARY KEY(partition))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

        var nPartitions = 100;
        Map<Integer, float[]> vectorsByKey = new HashMap<>();

        for (int i = 1; i <= nPartitions; i++)
        {
            float[] vector = {(float) i, (float) i};
            execute("INSERT INTO %s (partition, val) VALUES (?, ?)", i, vector(vector));
            vectorsByKey.put(i, vector);
        }

        var queryVector = vector(new float[] { 1.5f, 1.5f });
        CheckedFunction tester = () -> {
            for (int i = 1; i <= nPartitions; i++)
            {
                UntypedResultSet result = execute("SELECT partition FROM %s WHERE token(partition) > token(?) ORDER BY val ann of ? LIMIT 1000", i, queryVector);
                assertThat(keys(result)).containsExactlyInAnyOrderElementsOf(keysWithLowerBound(vectorsByKey.keySet(), i, false));

                result = execute("SELECT partition FROM %s WHERE token(partition) >= token(?) ORDER BY val ann of ? LIMIT 1000", i, queryVector);
                assertThat(keys(result)).containsExactlyInAnyOrderElementsOf(keysWithLowerBound(vectorsByKey.keySet(), i, true));

                result = execute("SELECT partition FROM %s WHERE token(partition) < token(?) ORDER BY val ann of ? LIMIT 1000", i, queryVector);
                assertThat(keys(result)).containsExactlyInAnyOrderElementsOf(keysWithUpperBound(vectorsByKey.keySet(), i, false));

                result = execute("SELECT partition FROM %s WHERE token(partition) <= token(?) ORDER BY val ann of ? LIMIT 1000", i, queryVector);
                assertThat(keys(result)).containsExactlyInAnyOrderElementsOf(keysWithUpperBound(vectorsByKey.keySet(), i, true));

                for (int j = 1; j <= nPartitions; j++)
                {
                    result = execute("SELECT partition FROM %s WHERE token(partition) >= token(?) AND token(partition) <= token(?) ORDER BY val ann of ? LIMIT 1000", i, j, queryVector);
                    assertThat(keys(result)).containsExactlyInAnyOrderElementsOf(keysInBounds(vectorsByKey.keySet(), i, true, j, true));

                    result = execute("SELECT partition FROM %s WHERE token(partition) > token(?) AND token(partition) <= token(?) ORDER BY val ann of ? LIMIT 1000", i, j, queryVector);
                    assertThat(keys(result)).containsExactlyInAnyOrderElementsOf(keysInBounds(vectorsByKey.keySet(), i, false, j, true));

                    result = execute("SELECT partition FROM %s WHERE token(partition) >= token(?) AND token(partition) < token(?) ORDER BY val ann of ? LIMIT 1000", i, j, queryVector);
                    assertThat(keys(result)).containsExactlyInAnyOrderElementsOf(keysInBounds(vectorsByKey.keySet(), i, true, j, false));

                    result = execute("SELECT partition FROM %s WHERE token(partition) > token(?) AND token(partition) < token(?) ORDER BY val ann of ? LIMIT 1000", i, j, queryVector);
                    assertThat(keys(result)).containsExactlyInAnyOrderElementsOf(keysInBounds(vectorsByKey.keySet(), i, false, j, false));
                }
            }
        };

        tester.apply();

        flush();

        tester.apply();
    }

    private Collection<Integer> keys(UntypedResultSet result)
    {
        List<Integer> keys = new ArrayList<>(result.size());
        for (UntypedResultSet.Row row : result)
            keys.add(row.getInt("partition"));
        return keys;
    }

    private Collection<Integer> keysWithLowerBound(Collection<Integer> keys, int leftKey, boolean leftInclusive)
    {
        return keysInTokenRange(keys, partitioner.getToken(Int32Type.instance.decompose(leftKey)), leftInclusive,
                                partitioner.getMaximumTokenForSplitting().getToken(), true);
    }

    private Collection<Integer> keysWithUpperBound(Collection<Integer> keys, int rightKey, boolean rightInclusive)
    {
        return keysInTokenRange(keys, partitioner.getMinimumToken().getToken(), true,
                                partitioner.getToken(Int32Type.instance.decompose(rightKey)), rightInclusive);
    }

    private Collection<Integer> keysInBounds(Collection<Integer> keys, int leftKey, boolean leftInclusive, int rightKey, boolean rightInclusive)
    {
        return keysInTokenRange(keys, partitioner.getToken(Int32Type.instance.decompose(leftKey)), leftInclusive,
                                partitioner.getToken(Int32Type.instance.decompose(rightKey)), rightInclusive);
    }

    private Collection<Integer> keysInTokenRange(Collection<Integer> keys, Token leftToken, boolean leftInclusive, Token rightToken, boolean rightInclusive)
    {
        long left = leftToken.getLongValue();
        long right = rightToken.getLongValue();
        return keys.stream()
               .filter(k -> {
                   long t = partitioner.getToken(Int32Type.instance.decompose(k)).getLongValue();
                   return (left < t || left == t && leftInclusive) && (t < right || t == right && rightInclusive);
               }).collect(Collectors.toSet());
    }

    @Test
    public void selectFloatVectorFunctions()
    {
        createTable(KEYSPACE, "CREATE TABLE %s (pk int primary key, value vector<float, 2>)");

        // basic functionality
        Vector<Float> q = vector(1f, 2f);
        execute("INSERT INTO %s (pk, value) VALUES (0, ?)", vector(1f, 2f));
        execute("SELECT similarity_cosine(value, value) FROM %s WHERE pk=0");

        // type inference checks
        var result = execute("SELECT similarity_cosine(value, ?) FROM %s WHERe pk=0", q);
        assertRows(result, row(1f));
        result = execute("SELECT similarity_euclidean(value, ?) FROM %s WHERe pk=0", q);
        assertRows(result, row(1f));
        execute("SELECT similarity_cosine(?, value) FROM %s WHERE pk=0", q);
        assertThatThrownBy(() -> execute("SELECT similarity_cosine(?, ?) FROM %s WHERE pk=0", q, q))
        .hasMessageContaining("Cannot infer type of argument ?");

        // with explicit typing
        execute("SELECT similarity_cosine((vector<float, 2>) ?, ?) FROM %s WHERE pk=0", q, q);
        execute("SELECT similarity_cosine(?, (vector<float, 2>) ?) FROM %s WHERE pk=0", q, q);
        execute("SELECT similarity_cosine((vector<float, 2>) ?, (vector<float, 2>) ?) FROM %s WHERE pk=0", q, q);
    }

    @Test
    public void selectSimilarityWithAnn()
    {
        createTable("CREATE TABLE %s (pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, str_val, val) VALUES (0, 'A', [1.0, 2.0, 3.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (1, 'B', [2.0, 3.0, 4.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (2, 'C', [3.0, 4.0, 5.0])");
        execute("INSERT INTO %s (pk, str_val, val) VALUES (3, 'D', [4.0, 5.0, 6.0])");

        Vector<Float> q = vector(1.5f, 2.5f, 3.5f);
        var result = execute("SELECT str_val, similarity_cosine(val, ?) FROM %s ORDER BY val ANN OF ? LIMIT 2",
                q, q);

        assertRowsIgnoringOrder(result,
                row("A", 0.9987074f),
                row("B", 0.9993764f));
    }

    @Test
    public void testFilteringOnVectorEqualityWithAnn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, x int, v vector<float, 2>, v2 vector<float, 2>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        createIndex("CREATE CUSTOM INDEX ON %s(v2) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, x, v, v2) VALUES (?, ?, ?, ?)",
                    i, i % 2, vector((float) i, (float) i), vector((float) (i % 3), (float) (i % 3)));

        // The index on v2 only serves ANN ordering, so equality on v2 is applied by filtering.
        beforeAndAfterFlush(() -> {
            assertInvalidMessage(StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE,
                                 "SELECT pk FROM %s WHERE v2 = [1, 1] ORDER BY v ANN OF [5.1, 5.1] LIMIT 2");
            assertRows(execute("SELECT pk FROM %s WHERE v2 = [1, 1] ORDER BY v ANN OF [5.1, 5.1] LIMIT 2 ALLOW FILTERING"),
                       row(4), row(7));
            assertRows(execute("SELECT pk FROM %s WHERE x = 1 AND v2 = [1, 1] ORDER BY v ANN OF [5.1, 5.1] LIMIT 2 ALLOW FILTERING"),
                       row(7), row(1));
        });
    }

    @Test
    public void testFilteringOnIndexedVectorClusteringColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck vector<float, 2>, v vector<float, 2>, PRIMARY KEY(pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, ck, v) VALUES (1, [1, 2], [1, 2])");
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, [1, 3], [1, 3])");

        beforeAndAfterFlush(() -> {
            assertInvalidMessage(StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE,
                                 "SELECT pk FROM %s WHERE ck = [1, 2]");
            assertRows(execute("SELECT pk FROM %s WHERE ck = [1, 2] ALLOW FILTERING"), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE ck = [1, 2] ORDER BY v ANN OF [1, 2] LIMIT 5 ALLOW FILTERING"), row(1));
        });
    }

    @Test
    public void testAnnOnVectorClusteringColumnWithFilteringOnLaterColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck vector<float, 2>, c0 int, c1 int, PRIMARY KEY(pk, ck, c0, c1))");
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        createIndex("CREATE CUSTOM INDEX ON %s(c1) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, ck, c0, c1) VALUES (1, [1, 2], 0, 7)");
        execute("INSERT INTO %s (pk, ck, c0, c1) VALUES (1, [3, 4], 0, 7)");
        execute("INSERT INTO %s (pk, ck, c0, c1) VALUES (1, [1, 2], 1, 8)");

        beforeAndAfterFlush(() -> assertRows(execute("SELECT c0 FROM %s WHERE pk = 1 AND ck = [1, 2] AND c1 = 7 ORDER BY ck ANN OF [3, 4] LIMIT 5 ALLOW FILTERING"),
                                             row(0)));
    }

    @Test
    public void testTwoPredicatesWithUnnecessaryAllowFiltering()
    {
        createTable("CREATE TABLE %s (pk int, b int, v vector<float, 3>, PRIMARY KEY(pk, b))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, b, v) VALUES (0, 0, [1.0, 2.0, 3.0])");
        execute("INSERT INTO %s (pk, b, v) VALUES (1, 2, [2.0, 3.0, 4.0])");
        execute("INSERT INTO %s (pk, b, v) VALUES (2, 4, [3.0, 4.0, 5.0])");
        execute("INSERT INTO %s (pk, b, v) VALUES (3, 6, [4.0, 5.0, 6.0])");

        // Choose a vector closer to b = 0 to ensure that b's restriction is applied.
        assertRows(execute("SELECT pk FROM %s WHERE b > 2 ORDER BY v ANN OF [1,2,3] LIMIT 2 ALLOW FILTERING;"),
                   row(2), row(3));
    }

    @Test
    public void testFilteringOnOperatorNotSupportedByIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, str text, v vector<float, 2>, v2 vector<float, 2>, PRIMARY KEY(pk))");
        String strIndex = createIndex("CREATE CUSTOM INDEX ON %s(str) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        createIndex("CREATE CUSTOM INDEX ON %s(v2) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, str, v, v2) VALUES (?, ?, ?, ?)",
                    i, i % 2 == 0 ? "a" : "b", vector((float) i, (float) i), vector((float) i, (float) i));

        // The indexes on str and v2 don't support range or IN restrictions, and a hint can exclude the index on str, so
        // these restrictions are applied by filtering.
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk FROM %s WHERE str > 'a' ORDER BY v ANN OF [5.1, 5.1] LIMIT 3 ALLOW FILTERING"),
                       row(5), row(7), row(3));
            assertRows(execute("SELECT pk FROM %s WHERE v2 > [4, 4] ORDER BY v ANN OF [0, 0] LIMIT 3 ALLOW FILTERING"),
                       row(5), row(6), row(7));
            assertRows(execute("SELECT pk FROM %s WHERE str IN ('b', 'c') ORDER BY v ANN OF [5.1, 5.1] LIMIT 3 ALLOW FILTERING"),
                       row(5), row(7), row(3));
            assertRows(execute("SELECT pk FROM %s WHERE str = 'b' ORDER BY v ANN OF [5.1, 5.1] LIMIT 3 ALLOW FILTERING WITH excluded_indexes = {" + strIndex + '}'),
                       row(5), row(7), row(3));
        });
    }

    @Test
    public void testInRestrictionOnIndexedColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, x int, v vector<float, 2>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

        List<Object[]> inPositiveTokens = new ArrayList<>();
        for (int i = 0; i < 100; i++)
        {
            execute("INSERT INTO %s (pk, x, v) VALUES (?, ?, ?)", i, i % 10, vector((float) i, (float) i));
            if ((i % 10 == 1 || i % 10 == 2) && (long) partitioner.getToken(Int32Type.instance.decompose(i)).getTokenValue() >= 0)
                inPositiveTokens.add(row(i));
        }

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk FROM %s WHERE x IN (1, 2) ORDER BY v ANN OF [50, 50] LIMIT 5 ALLOW FILTERING"),
                       row(51), row(52), row(42), row(41), row(61));
            assertRowCount(execute("SELECT pk FROM %s WHERE x IN (1, 2) ORDER BY v ANN OF [50, 50] LIMIT 50 ALLOW FILTERING"), 20);
            // in a restricted token range, forceBruteForceQueries chooses between brute force and graph search
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE token(pk) >= 0 AND x IN (1, 2) ORDER BY v ANN OF [50, 50] LIMIT 50 ALLOW FILTERING"),
                                    inPositiveTokens.toArray(new Object[0][]));
        });
    }

    @Test
    public void testInRestrictionOnStaticColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v vector<float, 2>, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        for (int pk = 0; pk < 5; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk);
            for (int ck = 0; ck < 3; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, vector((float) (pk * 3 + ck), (float) (pk * 3 + ck)));
        }

        beforeAndAfterFlush(() -> assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE s IN (1, 3) ORDER BY v ANN OF [4, 4] LIMIT 10 ALLOW FILTERING"),
                                                          row(1, 0), row(1, 1), row(1, 2), row(3, 0), row(3, 1), row(3, 2)));
    }

    @Test
    public void testNegatedPredicates() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, x int, s set<int>, m map<int, int>, e map<int, text>, v vector<float, 2>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(KEYS(m)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(ENTRIES(e)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

        for (int i = 0; i < 20; i++)
            execute("INSERT INTO %s (pk, x, s, m, e, v) VALUES (?, ?, ?, ?, ?, ?)",
                    i, i, set(i), map(i, i), map(1, i % 2 == 0 ? "a" : "b", 2, "c"), vector((float) i, (float) i));

        // the rows nearest to [5.1, 5.1] are 5, 6, 4, 7, 3, 8
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk FROM %s WHERE x != 5 ORDER BY v ANN OF [5.1, 5.1] LIMIT 1 ALLOW FILTERING"), row(6));
            assertRows(execute("SELECT pk FROM %s WHERE x != 5 ORDER BY v ANN OF [5.1, 5.1] LIMIT 3 ALLOW FILTERING"), row(6), row(4), row(7));
            assertRows(execute("SELECT pk FROM %s WHERE x NOT IN (5, 6) ORDER BY v ANN OF [5.1, 5.1] LIMIT 3 ALLOW FILTERING"), row(4), row(7), row(3));
            assertRows(execute("SELECT pk FROM %s WHERE s NOT CONTAINS 5 ORDER BY v ANN OF [5.1, 5.1] LIMIT 3 ALLOW FILTERING"), row(6), row(4), row(7));
            assertRows(execute("SELECT pk FROM %s WHERE m NOT CONTAINS KEY 5 ORDER BY v ANN OF [5.1, 5.1] LIMIT 3 ALLOW FILTERING"), row(6), row(4), row(7));
            assertRows(execute("SELECT pk FROM %s WHERE e[1] != 'b' ORDER BY v ANN OF [5.1, 5.1] LIMIT 3 ALLOW FILTERING"), row(6), row(4), row(8));
            assertRows(execute("SELECT pk FROM %s WHERE x > 3 AND x != 5 ORDER BY v ANN OF [5.1, 5.1] LIMIT 3 ALLOW FILTERING"), row(6), row(4), row(7));
        });
    }

    @Test
    public void testFrozenMapRestrictionsWithAnn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, full_map frozen<map<int, text>>, entries_map frozen<map<int, text>>, " +
                    "both_map frozen<map<int, text>>, v vector<float, 2>)");
        createIndex("CREATE CUSTOM INDEX ON %s(FULL(full_map)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(ENTRIES(entries_map)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(FULL(both_map)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(ENTRIES(both_map)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

        execute("INSERT INTO %s (pk, full_map, entries_map, both_map, v) VALUES (0, {1: 'b'}, {1: 'b'}, {1: 'b'}, [1, 2])");
        execute("INSERT INTO %s (pk, full_map, entries_map, both_map, v) VALUES (1, {1: 'c'}, {1: 'c'}, {1: 'c'}, [1, 2.1])");
        execute("INSERT INTO %s (pk, full_map, entries_map, both_map, v) VALUES (2, {1: 'b', 2: 'd'}, {1: 'b', 2: 'd'}, {1: 'b', 2: 'd'}, [1, 2.2])");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk FROM %s WHERE full_map[1] = 'b' ORDER BY v ANN OF [1, 2] LIMIT 3 ALLOW FILTERING"),
                       row(0), row(2));
            assertRows(execute("SELECT pk FROM %s WHERE entries_map = {1: 'b'} ORDER BY v ANN OF [1, 2] LIMIT 3 ALLOW FILTERING"),
                       row(0));
            assertRows(execute("SELECT pk FROM %s WHERE both_map[1] = 'b' ORDER BY v ANN OF [1, 2] LIMIT 3"),
                       row(0), row(2));
            assertRows(execute("SELECT pk FROM %s WHERE both_map = {1: 'b'} ORDER BY v ANN OF [1, 2] LIMIT 3"),
                       row(0));
        });
    }

    @Test
    public void testMultipleVectorsInMemoryWithPredicate()
    {
        createTable(KEYSPACE, "CREATE TABLE %s (pk int, val text, vec vector<float, 2>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        // When we search the memtable, we filter out PKs outside the memtable's bounrdaries.
        // Persist two rows and push to sstable that will be outside of bounds.
        execute("INSERT INTO %s (pk, val, vec) VALUES (1, 'match me', [1, 1])");
        execute("INSERT INTO %s (pk, val, vec) VALUES (5, 'match me', [1, 1])");
        flush();
        execute("INSERT INTO %s (pk, val, vec) VALUES (2, 'match me', [1, 1])");
        execute("INSERT INTO %s (pk, val, vec) VALUES (3, 'match me', [1, 1])");
        execute("INSERT INTO %s (pk, val, vec) VALUES (4, 'match me', [1, 1])");
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE val = 'match me' ORDER BY vec ANN OF [1,1] LIMIT 5"),
                                row(1), row(2), row(3), row(4), row(5));
    }

    @Test
    public void testSomeStaticColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, x int, s int static, s2 int static, v vector<float, 2>, PRIMARY KEY(pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

        for (int pk = 0; pk < 3; pk++)
        {
            execute("INSERT INTO %s (pk, s, s2) VALUES (?, ?, ?)", pk, pk, pk);
            for (int ck = 0; ck < 2; ck++)
                execute("INSERT INTO %s (pk, ck, x, v) VALUES (?, ?, ?, ?)", pk, ck, ck, vector((float) (pk * 2 + ck), (float) (pk * 2 + ck)));
        }

        beforeAndAfterFlush(() -> {
            assertRowsNet(executeNet("SELECT pk, ck, s2 FROM %s ORDER BY v ANN OF [0, 0] LIMIT 3"),
                          row(0, 0, 0), row(0, 1, 0), row(1, 0, 1));
            assertRowsNet(executeNet("SELECT pk, ck, s2 FROM %s WHERE x = 1 ORDER BY v ANN OF [0, 0] LIMIT 3"),
                          row(0, 1, 0), row(1, 1, 1), row(2, 1, 2));
            assertRowsNet(executeNet("SELECT pk, ck, s2 FROM %s WHERE pk = 1 AND x = 1 ORDER BY v ANN OF [0, 0] LIMIT 3"),
                          row(1, 1, 1));
        });
    }

    @Test
    public void multiPartitionUpdateMultiIndexTest()
    {
        createTable("CREATE TABLE %s (pk int, row_v vector<float, 2>, metadata map<text, text>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(entries(metadata)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(row_v) USING 'StorageAttachedIndex'");

        String select = "SELECT * FROM %s WHERE metadata['map_k'] = 'map_v' AND pk = 0 ORDER BY row_v ann of [0.1, 0.2] LIMIT 4";
        assertRows(execute(select));

        execute("INSERT INTO %s (pk, metadata, row_v) VALUES (0, {'map_k' : 'map_v'}, [0.11, 0.19])");
        Object[] row = row(0, map("map_k", "map_v"), vector(0.11f, 0.19f));
        assertRows(execute(select), row);

        execute("INSERT INTO %s (pk, metadata, row_v) VALUES (10, {'map_k' : 'map_v'}, [0.11, 0.19])");
        assertRows(execute(select), row);
    }

    @Test
    public void testStaticVectorColumnPartitionWithoutRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, x int, s int static, sv vector<float, 2> static, PRIMARY KEY(pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(sv) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

        execute("INSERT INTO %s (pk, s, sv) VALUES (0, 1, [0, 0])");
        execute("INSERT INTO %s (pk, ck, x, s, sv) VALUES (1, 1, 1, 1, [1, 1])");
        execute("INSERT INTO %s (pk, s, sv) VALUES (2, 2, [2, 2])");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk, ck FROM %s ORDER BY sv ANN OF [0, 0] LIMIT 1"), row(0, null));
            assertRows(execute("SELECT pk, ck FROM %s ORDER BY sv ANN OF [0, 0] LIMIT 3"), row(0, null), row(1, 1), row(2, null));
            assertRows(execute("SELECT pk, ck FROM %s WHERE s = 1 ORDER BY sv ANN OF [0, 0] LIMIT 1"), row(0, null));
            assertRows(execute("SELECT pk, ck FROM %s WHERE s = 1 ORDER BY sv ANN OF [0, 0] LIMIT 3"), row(0, null), row(1, 1));
            assertRowsNet(executeNet("SELECT pk, ck FROM %s ORDER BY sv ANN OF [0, 0] LIMIT 3"), row(0, null), row(1, 1), row(2, null));
            assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 0 ORDER BY sv ANN OF [0, 0] LIMIT 3"), row(0, null));
            assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 0 AND ck > 0 ORDER BY sv ANN OF [0, 0] LIMIT 3"));
        });

        // partition 0 then has only deleted rows
        execute("INSERT INTO %s (pk, ck, x) VALUES (0, 1, 1)");
        execute("INSERT INTO %s (pk, ck, x) VALUES (0, 2, 1)");
        flush();
        execute("DELETE FROM %s WHERE pk = 0 AND ck = 1");
        execute("DELETE FROM %s WHERE pk = 0 AND ck = 2");
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk, ck FROM %s ORDER BY sv ANN OF [0, 0] LIMIT 2"), row(0, null), row(1, 1));
            assertRowsNet(executeNet("SELECT pk, ck FROM %s ORDER BY sv ANN OF [0, 0] LIMIT 2"), row(0, null), row(1, 1));
        });
    }

    @Test
    public void testStaticVectorColumnIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, val vector<float, 2> static, PRIMARY KEY(pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, ck, val) VALUES (0, 1, [1,0])");
        execute("INSERT INTO %s (pk, ck)      VALUES (0, 2)");
        execute("INSERT INTO %s (pk, ck, val) VALUES (1, 3, [0,-1])");
        execute("INSERT INTO %s (pk, ck, val) VALUES (2, 4, [0,1])");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT ck FROM %s ORDER BY val ANN OF [0,1] LIMIT 3"), row(4), row(1), row(2));
            assertRows(execute("SELECT ck FROM %s ORDER BY val ANN OF [0,1] LIMIT 2"), row(4), row(1));
        });
    }

    @Test
    public void testStaticColumnPredicate() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, sval vector<float, 2> static, val vector<float, 2>, PRIMARY KEY(pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(sval) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

        // the rows are ordered by their distance to [0, 0] as by (pk, ck)
        for (int pk = 0; pk < 4; pk++)
        {
            execute("INSERT INTO %s (pk, s, sval) VALUES (?, ?, ?)", pk, pk % 2, vector((float) -pk, (float) -pk));
            for (int ck = 0; ck < 3; ck++)
                execute("INSERT INTO %s (pk, ck, val) VALUES (?, ?, ?)", pk, ck, vector((float) (pk * 3 + ck), (float) (pk * 3 + ck)));
        }

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk, ck FROM %s WHERE s = 1 ORDER BY val ANN OF [0, 0] LIMIT 3"),
                       row(1, 0), row(1, 1), row(1, 2));
            assertRows(execute("SELECT pk, ck FROM %s WHERE s = 1 ORDER BY val ANN OF [0, 0] LIMIT 10"),
                       row(1, 0), row(1, 1), row(1, 2), row(3, 0), row(3, 1), row(3, 2));
            assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 3 AND ck > 0 AND s = 1 ORDER BY val ANN OF [0, 0] LIMIT 1"),
                       row(3, 1));
            assertRows(execute("SELECT pk, ck FROM %s WHERE s = 1 ORDER BY sval ANN OF [-9, -9] LIMIT 3"),
                       row(3, 0), row(3, 1), row(3, 2));
        });

        // the static rows are then in a different memtable or sstable than the rows
        execute("UPDATE %s SET s = 1 WHERE pk = 0");
        execute("UPDATE %s SET s = 0 WHERE pk = 1");
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk, ck FROM %s WHERE s = 1 ORDER BY val ANN OF [0, 0] LIMIT 4"),
                       row(0, 0), row(0, 1), row(0, 2), row(3, 0));
            assertRows(execute("SELECT pk, ck FROM %s WHERE s = 0 ORDER BY val ANN OF [0, 0] LIMIT 2"),
                       row(1, 0), row(1, 1));
        });
    }

    @Test
    public void testStaticColumnPredicateWithVectorClusteringColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck vector<float, 2>, s int static, PRIMARY KEY(pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

        execute("INSERT INTO %s (pk, ck, s) VALUES (0, [1, 1], 0)");
        execute("INSERT INTO %s (pk, ck) VALUES (0, [2, 2])");
        execute("INSERT INTO %s (pk, ck, s) VALUES (1, [3, 3], 1)");
        execute("INSERT INTO %s (pk, ck) VALUES (1, [4, 4])");

        beforeAndAfterFlush(() -> assertRows(execute("SELECT pk, ck FROM %s WHERE s = 1 ORDER BY ck ANN OF [0, 0] LIMIT 2"),
                                             row(1, vector(3f, 3f)), row(1, vector(4f, 4f))));
    }

    @Test
    public void testStaticVectorColumnWithPredicate() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, x int, sv vector<float, 2> static, PRIMARY KEY(pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(sv) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

        for (int pk = 0; pk < 5; pk++)
        {
            // partition 4 has no vector
            if (pk < 4)
                execute("INSERT INTO %s (pk, sv) VALUES (?, ?)", pk, vector((float) pk, (float) pk));
            for (int ck = 0; ck < 3; ck++)
                execute("INSERT INTO %s (pk, ck, x) VALUES (?, ?, ?)", pk, ck, ck % 2);
        }

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk, ck FROM %s WHERE x = 1 ORDER BY sv ANN OF [0, 0] LIMIT 2"),
                       row(0, 1), row(1, 1));
            assertRows(execute("SELECT pk, ck FROM %s WHERE x = 0 ORDER BY sv ANN OF [0, 0] LIMIT 3"),
                       row(0, 0), row(0, 2), row(1, 0));
            assertRows(execute("SELECT pk, ck FROM %s WHERE x = 1 ORDER BY sv ANN OF [0, 0] LIMIT 10"),
                       row(0, 1), row(1, 1), row(2, 1), row(3, 1));
            assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 2 AND ck > 0 AND x = 0 ORDER BY sv ANN OF [0, 0] LIMIT 3"),
                       row(2, 2));
        });

        // the vectors and the restricted values are then in different memtables or sstables
        execute("UPDATE %s SET sv = [9, 9] WHERE pk = 0");
        flush();
        execute("UPDATE %s SET x = 2 WHERE pk = 3 AND ck = 0");
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk, ck FROM %s WHERE x = 1 ORDER BY sv ANN OF [0, 0] LIMIT 10"),
                       row(1, 1), row(2, 1), row(3, 1), row(0, 1));
            assertRows(execute("SELECT pk, ck FROM %s WHERE x = 2 ORDER BY sv ANN OF [0, 0] LIMIT 10"),
                       row(3, 0));
        });
    }

    @Test
    public void testTooManyMaterializedKeys() throws Throwable
    {
        int originalValue = QueryController.MAX_MATERIALIZED_KEYS;
        QueryController.MAX_MATERIALIZED_KEYS = 10;
        try
        {
            createTable("CREATE TABLE %s (pk int primary key, i int, val vector<float, 2>)");
            createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(i) USING 'StorageAttachedIndex'");

            for (int i = 1; i <= QueryController.MAX_MATERIALIZED_KEYS * 10; i++)
                execute("INSERT INTO %s (pk, i, val) VALUES (?, ?, [1,0])", i, i);

            beforeAndAfterFlush(() -> {
                // Search for less than half of the table, which is over the MAX_MATERIALIZED_KEYS value to trigger
                // the switched order by then filter query execution.
                UntypedResultSet rows = execute("SELECT pk FROM %s WHERE i < ? ORDER BY val ANN OF [0,1] LIMIT 3", QueryController.MAX_MATERIALIZED_KEYS * 2);
                assertRowCount(rows, 3);
            });
        }
        finally
        {
            QueryController.MAX_MATERIALIZED_KEYS = originalValue;
        }
    }

    @Test
    public void testOneDimensionWithCompressedVectors()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val vector<float, 1>)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        for (int i = 0; i < OnHeapGraph.MIN_PQ_ROWS; i++)
            execute("INSERT INTO %s (pk, val) VALUES (?, ?)", i, vector((float) i));
        flush();
        // compressed vectors are approximate, so a small limit can miss the nearest row
        assertThat(getRows(execute("SELECT pk FROM %s ORDER BY val ANN OF [0.1] LIMIT 50"))[0]).containsExactly(0);

        execute("INSERT INTO %s (pk, val) VALUES (-1, [-5.0])");
        flush();
        compact();
        assertThat(getRows(execute("SELECT pk FROM %s ORDER BY val ANN OF [-4.0] LIMIT 50"))[0]).containsExactly(-1);
    }
}
