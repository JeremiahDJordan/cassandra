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

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.UnavailableException;

/**
 * Tests the guardrail on filtering queries that intersect mutable columns, {@link Guardrails#intersectFilteringQueryEnabled}.
 */
public class GuardrailIntersectFilteringQueryTest extends GuardrailTester
{
    private static final String WARNING = "Filtering query with intersection on mutable columns";

    @Before
    public void setupTest()
    {
        // the reads need reconciliation only with several replicas
        schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '2'}");
        createTable("CREATE TABLE %s (k int, c int, st int static, a int, b int, s set<int>, m map<text, int>, PRIMARY KEY (k, c))");
    }

    @After
    public void teardownTest()
    {
        schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}");
    }

    @Test
    public void testLocalQuorumWithOneLocalReplica() throws Throwable
    {
        replicateToTwoDatacenters();
        assertValid(() -> select("a = 1 AND b = 2", ConsistencyLevel.LOCAL_QUORUM));
        assertWarns(() -> select("a = 1 AND b = 2"), WARNING);
    }

    @Test
    public void testSerialRead() throws Throwable
    {
        replicateToTwoDatacenters();
        assertValid(() -> select("k = 0 AND a = 1 AND b = 2", ConsistencyLevel.LOCAL_SERIAL));
        assertWarns(() -> select("k = 0 AND a = 1 AND b = 2", ConsistencyLevel.SERIAL), WARNING);
    }

    @Test
    public void testReadsThroughAccord() throws Throwable
    {
        replicateToTwoDatacenters();

        createTable("CREATE TABLE %s (k int PRIMARY KEY, a int, b int) WITH transactional_mode = 'full'");
        assertValid(() -> select("k = 0 AND a = 1 AND b = 2", ConsistencyLevel.QUORUM));
        dropTable("DROP TABLE %s");

        // only serial reads of a partition are executed by Accord
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a int, b int) WITH transactional_mode = 'mixed_reads'");
        assertValid(() -> select("k = 0 AND a = 1 AND b = 2", ConsistencyLevel.SERIAL));
        assertWarns(() -> select("k = 0 AND a = 1 AND b = 2", ConsistencyLevel.QUORUM), WARNING);
        assertWarns(() -> select("a = 1 AND b = 2", ConsistencyLevel.SERIAL), WARNING);
        createIndex("CREATE CUSTOM INDEX ON %s (a) USING 'StorageAttachedIndex'");
        assertValid(() -> select("k = 0 AND a = 1 AND b = 2", ConsistencyLevel.SERIAL));
        dropTable("DROP TABLE %s");
    }

    @Test
    public void testDisjunctions() throws Throwable
    {
        assertWarns(() -> select("a = 1 AND b = 2"), WARNING);
        assertWarns(() -> select("st = 1 AND a = 2"), WARNING);
        assertWarns(() -> select("a = 1 AND (b = 2 OR st = 1)"), WARNING);
        assertWarns(() -> select("(st = 1 AND a = 1) OR b = 2"), WARNING);
        assertWarns(() -> select("s CONTAINS 1 AND s CONTAINS 2"), WARNING);
        assertWarns(() -> select("a = 1 AND (b = 2 OR s CONTAINS 1)"), WARNING);
        assertWarns(() -> select("s CONTAINS 1 AND (s CONTAINS 2 OR c = 1)"), WARNING);

        // the branches of a disjunction aren't intersected
        assertValid(() -> select("a = 1 OR b = 2"));
        assertValid(() -> select("st = 1 OR a = 2"));
        assertValid(() -> select("s CONTAINS 1 OR s CONTAINS 2"));
        assertValid(() -> select("k = 1 AND (s CONTAINS 1 OR s CONTAINS 2)"));
    }

    @Test
    public void testMapEntryBounds() throws Throwable
    {
        assertValid(() -> select("m['a'] > 1 AND m['a'] < 5"));
        assertWarns(() -> select("m['a'] > 1 AND m['b'] < 5"), WARNING);
    }

    private void replicateToTwoDatacenters()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.DATACENTER_SKIP_NAME_VALIDATION, true))
        {
            schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1, 'datacenter2': 1}");
        }
    }

    private void select(String where)
    {
        select(where, ConsistencyLevel.QUORUM);
    }

    private void select(String where, ConsistencyLevel consistency)
    {
        try
        {
            execute(userClientState, "SELECT * FROM %s WHERE " + where + " ALLOW FILTERING", consistency);
        }
        catch (UnavailableException e)
        {
            // the second replica doesn't exist, and the guardrail is checked before the read
        }
    }
}
