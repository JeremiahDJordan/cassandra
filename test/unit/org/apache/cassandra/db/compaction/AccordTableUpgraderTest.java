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

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.utils.OutputHandler;

public class AccordTableUpgraderTest extends CQLTester
{
    @BeforeClass
    public static void startAccord()
    {
        DatabaseDescriptor.setAccordTransactionsEnabled(true);
        AccordService.localStartup(ClusterMetadata.current().myNodeId());
        AccordService.distributedStartup();
    }

    @Test
    public void testKeepsLiveExpiringData() throws Throwable
    {
        for (String mode : new String[]{ "off", "full" })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH transactional_mode = '" + mode + '\'');
            execute("INSERT INTO %s (k, v) VALUES (1, 1) USING TTL 86400");
            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            try (LifecycleTransaction txn = cfs.getTracker().tryModify(cfs.getLiveSSTables(), OperationType.UPGRADE_SSTABLES))
            {
                new Upgrader(cfs, txn, new OutputHandler.LogOutput()).upgrade(false);
            }

            assertRows(execute("SELECT k, v FROM %s"), row(1, 1));
        }
    }
}
