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
package org.apache.cassandra.cql3.validation.entities;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;

import static org.junit.Assert.assertEquals;

public class TypeTest extends CQLTester
{
    @Test
    public void testNonExistingOnes() throws Throwable
    {
        assertInvalidMessage(String.format("Type '%s.type_does_not_exist' doesn't exist", KEYSPACE), "DROP TYPE " + KEYSPACE + ".type_does_not_exist");
        assertInvalidMessage("Type 'keyspace_does_not_exist.type_does_not_exist' doesn't exist", "DROP TYPE keyspace_does_not_exist.type_does_not_exist");

        execute("DROP TYPE IF EXISTS " + KEYSPACE + ".type_does_not_exist");
        execute("DROP TYPE IF EXISTS keyspace_does_not_exist.type_does_not_exist");
    }

    @Test
    public void testNowToUUIDCompatibility() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b uuid, PRIMARY KEY (a, b))");
        execute("INSERT INTO %s (a, b) VALUES (0, now())");
        UntypedResultSet results = execute("SELECT * FROM %s WHERE a=0 AND b < now()");
        assertEquals(1, results.size());
    }

    @Test
    public void testDateCompatibility() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b timestamp, c bigint, d varint, PRIMARY KEY (a, b, c, d))");

        execute("INSERT INTO %s (a, b, c, d) VALUES (0, to_unix_timestamp(now()), to_timestamp(now()), to_timestamp(now()))");
        UntypedResultSet results = execute("SELECT * FROM %s WHERE a=0 AND b <= to_unix_timestamp(now())");
        assertEquals(1, results.size());
    }

    @Test
    public void testSignExtendedVarintKeys() throws Throwable
    {
        for (String order : new String[] { "ASC", "DESC" })
        {
            createTable("CREATE TABLE %s (p int, k varint, c varint, v blob, PRIMARY KEY ((p, k), c)) " +
                        "WITH CLUSTERING ORDER BY (c " + order + ") AND memtable = 'trie'");

            // Put the rows in separate index blocks.
            ByteBuffer value = ByteBuffer.allocate(DatabaseDescriptor.getColumnIndexSize(16 * 1024));
            String key = "blobAsVarint(0x000000000000000001)";
            execute("INSERT INTO %s (p, k, c, v) VALUES (0, " + key + ", blobAsVarint(0xffffffffffffffff7f), ?)", value);
            execute("INSERT INTO %s (p, k, c, v) VALUES (0, " + key + ", blobAsVarint(0x000000000000000080), ?)", value);

            beforeAndAfterFlush(() ->
            {
                String select = "SELECT k, c FROM %s WHERE p = 0 AND k = " + key;
                Object[] negative = row(BigInteger.ONE, BigInteger.valueOf(-129));
                Object[] positive = row(BigInteger.ONE, BigInteger.valueOf(128));
                if (order.equals("ASC"))
                    assertRows(execute(select), negative, positive);
                else
                    assertRows(execute(select), positive, negative);
                assertRows(execute(select + " AND c = -129"), negative);
                assertRows(execute(select + " AND c = blobAsVarint(0x000000000000000080)"), positive);
            });
        }
    }

    @Test
    public void testSignExtendedVarintCollectionsAndDecimal() throws Throwable
    {
        createTable("CREATE TABLE %s (p int, d decimal, m map<varint, int>, s set<varint>, PRIMARY KEY (p, d)) " +
                    "WITH memtable = 'trie'");
        execute("INSERT INTO %s (p, d, m, s) VALUES (0, blobAsDecimal(0x00000002000000000000000001), " +
                "{blobAsVarint(0x000000000000000001): 1}, {blobAsVarint(0xfffffffffffffffffe)})");

        beforeAndAfterFlush(() ->
            assertRows(execute("SELECT d, m, s FROM %s WHERE p = 0 AND d = 0.01"),
                       row(new BigDecimal("0.01"), map(BigInteger.ONE, 1), set(BigInteger.valueOf(-2)))));
    }

    @Test
    public void testReversedTypeCompatibility() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b timeuuid, PRIMARY KEY (a, b)) WITH CLUSTERING ORDER BY (b DESC)");
        execute("INSERT INTO %s (a, b) VALUES (0, now())");
        UntypedResultSet results = execute("SELECT * FROM %s WHERE a=0 AND b < now()");
        assertEquals(1, results.size());
    }
}
