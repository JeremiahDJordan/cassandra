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

package org.apache.cassandra.db.compaction;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.junit.Assert.assertEquals;

public class AccordIndexTableCompactionTest extends CQLTester
{
    @BeforeClass
    public static void startAccord()
    {
        DatabaseDescriptor.setAccordTransactionsEnabled(true);
        Paxos.setPaxosVariant(Config.PaxosVariant.v2);
        AccordService.localStartup(ClusterMetadata.current().myNodeId());
        AccordService.distributedStartup();
    }

    @Test
    public void testLegacyIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'");
        testCompaction(createIndex("CREATE INDEX ON %s (v) USING 'legacy_local_table'"));
    }

    @Test
    public void testLegacyIndexOfAlteredTable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String index = createIndex("CREATE INDEX ON %s (v) USING 'legacy_local_table'");
        alterTable("ALTER TABLE %s WITH transactional_mode = 'full'");
        testCompaction(index);
    }

    private void testCompaction(String index) throws Throwable
    {
        disableCompaction();
        ColumnFamilyStore indexTable = getCurrentColumnFamilyStore().indexManager.getIndexByName(index).getBackingTable().get();
        indexTable.disableAutoCompaction();
        for (int v = 0; v < 2; v++)
        {
            execute("INSERT INTO %s (k, v) VALUES (1, ?)", v);
            flush();
        }

        assertEquals(2, indexTable.getLiveSSTables().size());
        indexTable.forceMajorCompaction();
        assertEquals(1, indexTable.getLiveSSTables().size());
        assertRows(execute("SELECT k FROM %s WHERE v = 1"), row(1));
    }
}
