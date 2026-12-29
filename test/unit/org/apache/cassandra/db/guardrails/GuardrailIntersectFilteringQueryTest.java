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

package org.apache.cassandra.db.guardrails;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.exceptions.UnavailableException;

public class GuardrailIntersectFilteringQueryTest extends GuardrailTester
{
    private static final String WARNING = "Filtering query with intersection on mutable columns";
    private static final String CREATE_TABLE = "CREATE TABLE %s (k int PRIMARY KEY, a int, b int)";
    private static final String RANGE_SELECT = "SELECT * FROM %s WHERE a = 1 AND b = 2 ALLOW FILTERING";
    private static final String SELECT = "SELECT * FROM %s WHERE k = 0 AND a = 1 AND b = 2 ALLOW FILTERING";

    @Before
    public void setupKeyspace()
    {
        ClusterMetadataTestHelper.register(2, "datacenter2", RACK1);
        schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1, 'datacenter2': 1}");
    }

    @Test
    public void testOneLocalReplica() throws Throwable
    {
        createTable(CREATE_TABLE);
        assertValid(() -> execute(userClientState, RANGE_SELECT, ConsistencyLevel.LOCAL_QUORUM));
        assertWarns(() -> select(RANGE_SELECT, ConsistencyLevel.QUORUM), WARNING);
    }

    @Test
    public void testSerialRead() throws Throwable
    {
        createTable(CREATE_TABLE);
        assertValid(() -> execute(userClientState, SELECT, ConsistencyLevel.LOCAL_SERIAL));
        assertWarns(() -> select(SELECT, ConsistencyLevel.SERIAL), WARNING);
    }

    @Test
    public void testAccordFull() throws Throwable
    {
        createTable(CREATE_TABLE + " WITH transactional_mode = 'full'");
        assertValid(() -> execute(userClientState, SELECT, ConsistencyLevel.QUORUM));
    }

    @Test
    public void testAccordMixedReads() throws Throwable
    {
        createTable(CREATE_TABLE + " WITH transactional_mode = 'mixed_reads'");
        assertValid(() -> execute(userClientState, SELECT, ConsistencyLevel.SERIAL));
        assertWarns(() -> select(SELECT, ConsistencyLevel.QUORUM), WARNING);
        assertWarns(() -> select(RANGE_SELECT, ConsistencyLevel.SERIAL), WARNING);
    }

    @Test
    public void testMapEntry() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<text, int>)");
        assertValid(() -> select("SELECT * FROM %s WHERE m['a'] != 1 AND m['a'] != 5 ALLOW FILTERING", ConsistencyLevel.QUORUM));
        assertWarns(() -> select("SELECT * FROM %s WHERE m['a'] != 1 AND m['b'] != 5 ALLOW FILTERING", ConsistencyLevel.QUORUM), WARNING);
    }

    private void select(String query, ConsistencyLevel cl)
    {
        try
        {
            execute(userClientState, query, cl);
        }
        catch (UnavailableException e)
        {
            // The second replica hasn't joined, and the guardrail is checked before the read.
        }
    }
}
