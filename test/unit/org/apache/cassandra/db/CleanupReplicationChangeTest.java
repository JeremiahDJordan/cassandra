/*
* Licensed to the Apache Software Foundation (ASF) under one
* or more contributor license agreements.  See the NOTICE file
* distributed with this work for additional information
* regarding copyright ownership.  The ASF licenses this file
* to you under the Apache License, Version 2.0 (the
* "License"); you may not use this file except in compliance
* with the License.  You may obtain a copy of the License at
*
*    http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing,
* software distributed under the License is distributed on an
* "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
* KIND, either express or implied.  See the License for the
* specific language governing permissions and limitations
* under the License.
*/
package org.apache.cassandra.db;

import java.io.IOException;
import java.io.UncheckedIOException;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * The node gets ranges, and data of them, before a cleanup collects the sstables.
 */
@RunWith(BMUnitRunner.class)
@BMRule(name = "Give the node ranges before the cleanup collects the sstables",
        targetClass = "org.apache.cassandra.db.ColumnFamilyStore",
        targetMethod = "markAllCompacting",
        targetLocation = "AT ENTRY",
        action = "org.apache.cassandra.db.CleanupReplicationChangeTest.duringCleanup()")
public class CleanupReplicationChangeTest extends CQLTester
{
    private static final int ROWS = 100;

    private static volatile Runnable duringCleanup;

    private TokenMetadata tokenMetadata;
    private InetAddressAndPort otherNode;
    private String keyspace;
    private String table;

    /** Called by the cleanup, once in each test. */
    public static void duringCleanup()
    {
        Runnable change = duringCleanup;
        duringCleanup = null;
        if (change != null)
            change.run();
    }

    @Before
    public void createTableOnTwoNodes() throws Throwable
    {
        // each node owns half of the ring
        tokenMetadata = StorageService.instance.getTokenMetadata();
        otherNode = InetAddressAndPort.getByName("127.0.0.2");
        tokenMetadata.updateNormalToken(new LongToken(0), FBUtilities.getBroadcastAddressAndPort());
        tokenMetadata.updateNormalToken(new LongToken(Long.MAX_VALUE), otherNode);
        keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        table = keyspace + '.' + createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, v int)");
    }

    @After
    public void removeOtherNodes() throws Throwable
    {
        duringCleanup = null;
        for (int i = 2; i <= 5; i++)
        {
            InetAddressAndPort node = InetAddressAndPort.getByName("127.0.0." + i);
            tokenMetadata.removeFromMoving(node);
            tokenMetadata.removeEndpoint(node);
        }
    }

    @Test
    public void testHigherReplicationFactor() throws Throwable
    {
        duringCleanup = () -> {
            schemaChange("ALTER KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            writeAndFlush();
        };
        assertCleanupKeepsRows();
    }

    @Test
    public void testPendingRanges() throws Throwable
    {
        duringCleanup = () -> {
            startDecommissionOfOtherNode();
            writeAndFlush();
        };
        assertCleanupKeepsRows();
    }

    @Test
    public void testPendingRangesInUserDefinedCleanup() throws Throwable
    {
        startDecommissionOfOtherNode();
        writeAndFlush();
        for (SSTableReader sstable : cfs().getLiveSSTables())
            CompactionManager.instance.forceUserDefinedCleanup(sstable.getFilename());
        assertEquals(ROWS, QueryProcessor.executeInternal("SELECT * FROM " + table).size());
    }

    /**
     * The node is a transient replica of a range and becomes a full one, so it has to keep the repaired rows.
     */
    @Test
    public void testPendingFullRangeOfTransientReplica() throws Throwable
    {
        int numTokens = DatabaseDescriptor.getRawConfig().num_tokens;
        DatabaseDescriptor.getRawConfig().num_tokens = 1;
        try
        {
            long unit = 1L << 60;
            InetAddressAndPort movingNode = InetAddressAndPort.getByName("127.0.0.3");
            tokenMetadata.updateNormalToken(new LongToken(-7 * unit), otherNode);
            tokenMetadata.updateNormalToken(new LongToken(-4 * unit), movingNode);
            tokenMetadata.updateNormalToken(new LongToken(-unit), InetAddressAndPort.getByName("127.0.0.4"));
            tokenMetadata.updateNormalToken(new LongToken(2 * unit), FBUtilities.getBroadcastAddressAndPort());
            tokenMetadata.updateNormalToken(new LongToken(5 * unit), InetAddressAndPort.getByName("127.0.0.5"));
            keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '3/1'}");
            table = keyspace + '.' + createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH read_repair = 'NONE'");

            String selectKeptRows = String.format("SELECT * FROM %s WHERE token(k) > %d AND token(k) <= %d", table, -7 * unit, 2 * unit);
            int[] rows = new int[1];
            duringCleanup = () -> {
                tokenMetadata.addMovingEndpoint(new LongToken(7 * unit), movingNode);
                tokenMetadata.calculatePendingRanges(Keyspace.open(keyspace).getReplicationStrategy(), keyspace);
                writeAndFlush();
                rows[0] = QueryProcessor.executeInternal(selectKeptRows).size();
                try
                {
                    cfs().getCompactionStrategyManager().mutateRepaired(cfs().getLiveSSTables(), 1, null, false);
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            };
            performCleanup();
            assertEquals(rows[0], QueryProcessor.executeInternal(selectKeptRows).size());
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().num_tokens = numTokens;
        }
    }

    private void startDecommissionOfOtherNode()
    {
        tokenMetadata.addLeavingEndpoint(otherNode);
        tokenMetadata.calculatePendingRanges(Keyspace.open(keyspace).getReplicationStrategy(), keyspace);
    }

    private ColumnFamilyStore cfs()
    {
        return Keyspace.open(keyspace).getColumnFamilyStores().iterator().next();
    }

    private void writeAndFlush()
    {
        for (int k = 0; k < ROWS; k++)
            QueryProcessor.executeInternal("INSERT INTO " + table + " (k, v) VALUES (?, ?)", k, k);
        Keyspace.open(keyspace).getColumnFamilyStores().forEach(cfs -> cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS));
    }

    private void performCleanup() throws Throwable
    {
        assertEquals(CompactionManager.AllSSTableOpStatus.SUCCESSFUL, CompactionManager.instance.performCleanup(cfs(), 1));
        assertNull("The node got no ranges", duringCleanup);
    }

    private void assertCleanupKeepsRows() throws Throwable
    {
        performCleanup();
        assertEquals(ROWS, QueryProcessor.executeInternal("SELECT * FROM " + table).size());
    }
}
