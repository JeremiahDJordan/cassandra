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

package org.apache.cassandra.db;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * Changes the ranges of a node before or during a cleanup.
 */
@RunWith(BMUnitRunner.class)
public class CleanupReplicationChangeTest extends CQLTester
{
    private static final int ROWS = 100;

    private static volatile Runnable duringCleanup;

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

    private void createTable(int replicationFactor)
    {
        keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + replicationFactor + '}');
        table = keyspace + '.' + createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, v int)");
    }

    @After
    public void clearChange()
    {
        duringCleanup = null;
    }

    @Test
    @BMRule(name = "Change the replication after the cleanup has read the cluster metadata",
            targetClass = "org.apache.cassandra.db.compaction.CompactionManager",
            targetMethod = "localWriteRanges",
            targetLocation = "AFTER INVOKE org.apache.cassandra.tcm.ClusterMetadata.current",
            action = "org.apache.cassandra.db.CleanupReplicationChangeTest.duringCleanup()")
    public void testChangeWhileReadingRanges() throws Throwable
    {
        createTable(1);
        writeAndFlush();

        // no other keyspace has this replication, so the earlier cluster metadata has no placement for it
        duringCleanup = () -> alterReplicationFactor(7);
        assertCleanupKeepsRows();
    }

    @Test
    @BMRule(name = "Change the replication before the cleanup collects the sstables",
            targetClass = "org.apache.cassandra.db.ColumnFamilyStore",
            targetMethod = "withAllSSTables",
            targetLocation = "AT ENTRY",
            action = "org.apache.cassandra.db.CleanupReplicationChangeTest.duringCleanup()")
    public void testWritesToNewRangesBeforeCollectingSSTables() throws Throwable
    {
        InetAddressAndPort otherNode = addOtherNode("127.0.0.2");
        createTable(1);

        duringCleanup = () -> {
            alterReplicationFactor(2);
            writeAndFlush();
        };
        assertCleanupKeepsRows();
        ClusterMetadataTestHelper.lazyLeave(otherNode, true).prepareLeave().startLeave().midLeave().finishLeave();
    }

    @Test
    public void testUserDefinedCleanupWhileOtherNodeLeaves() throws Throwable
    {
        InetAddressAndPort otherNode = addOtherNode("127.0.0.3");
        createTable(1);
        ClusterMetadataTestHelper.LeaveProcess leave = ClusterMetadataTestHelper.lazyLeave(otherNode, true).prepareLeave().startLeave();
        writeAndFlush();

        for (SSTableReader sstable : Keyspace.open(keyspace).getColumnFamilyStores().iterator().next().getLiveSSTables())
            CompactionManager.instance.forceUserDefinedCleanup(sstable.getFilename());
        assertEquals(ROWS, executeInternal("SELECT * FROM " + table).size());
        leave.midLeave().finishLeave();
    }

    /**
     * Adds a node opposite to this one in the ring, so that each owns half of it.
     */
    private static InetAddressAndPort addOtherNode(String address) throws Throwable
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        long token = metadata.tokenMap.tokens(metadata.myNodeId()).get(0).getLongValue();
        InetAddressAndPort otherNode = InetAddressAndPort.getByName(address);
        ClusterMetadataTestHelper.addEndpoint(otherNode, new LongToken(token + Long.MIN_VALUE));
        return otherNode;
    }

    private void alterReplicationFactor(int replicationFactor)
    {
        schemaChange("ALTER KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + replicationFactor + '}');
    }

    private void writeAndFlush()
    {
        for (int k = 0; k < ROWS; k++)
            executeInternal("INSERT INTO " + table + " (k, v) VALUES (?, ?)", k, k);
        Keyspace.open(keyspace).getColumnFamilyStores().forEach(cfs -> cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS));
    }

    private void assertCleanupKeepsRows() throws Throwable
    {
        ColumnFamilyStore cfs = Keyspace.open(keyspace).getColumnFamilyStores().iterator().next();
        assertEquals(CompactionManager.AllSSTableOpStatus.SUCCESSFUL, CompactionManager.instance.performCleanup(cfs, 1));
        assertNull("The replication wasn't changed", duringCleanup);
        assertEquals(ROWS, executeInternal("SELECT * FROM " + table).size());
    }
}
