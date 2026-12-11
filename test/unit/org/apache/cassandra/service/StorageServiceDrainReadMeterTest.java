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

package org.apache.cassandra.service;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertNotNull;

/**
 * A node drains once, so you shouldn't add tests to this class
 */
@RunWith(BMUnitRunner.class)
@BMRule(name = "Capture the read meter sync of an sstable",
        targetClass = "SSTableReader$GlobalTidy",
        targetMethod = "ensureReadMeter",
        targetLocation = "AT INVOKE scheduleAtFixedRate",
        action = "org.apache.cassandra.service.StorageServiceDrainReadMeterTest.captureReadMeterSync($@)")
public class StorageServiceDrainReadMeterTest
{
    private static final String KEYSPACE = "StorageServiceDrainReadMeterTest";
    private static final String TABLE = "Standard1";

    private static volatile Runnable readMeterSync;

    public static void captureReadMeterSync(Object[] args)
    {
        for (Object arg : args)
        {
            if (arg instanceof Runnable)
                readMeterSync = (Runnable) arg;
        }
    }

    @Test
    public void testReadMeterWritesAfterDrain() throws Exception
    {
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setSStableReadRatePersistenceEnabled(true);
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(KEYSPACE, TABLE));
        CompactionManager.instance.disableAutoCompaction();
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE);

        new RowUpdateBuilder(cfs.metadata(), 0, "key")
                .clustering("column")
                .add("val", ByteBufferUtil.bytes("value"))
                .build()
                .applyUnsafe();
        Util.flush(cfs);
        assertNotNull(readMeterSync);

        StorageService.instance.drain();

        // the read meter sync of the flushed sstable comes due after drain
        CompletableFuture.runAsync(readMeterSync).get(30, TimeUnit.SECONDS);
    }
}
