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

package org.apache.cassandra.db.compaction.simple;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.ExecutionException;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.Config.DiskAccessMode;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionTask;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.utils.TestHelper;

import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_CURSOR_COMPACTION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;


@Ignore
@RunWith(Parameterized.class)
public abstract class SimpleCompactionTest extends CQLTester
{
    @Parameterized.Parameter(0)
    public DiskAccessMode compactionReadDiskAccessMode;

    @Parameterized.Parameter(1)
    public boolean useCursors;

    @Parameterized.Parameters(name = "diskAccessMode={0},cursors={1}")
    public static Collection<Object[]> params()
    {
        return Arrays.asList(new Object[]{ DiskAccessMode.standard, true },
                             new Object[]{ DiskAccessMode.standard, false },
                             new Object[]{ DiskAccessMode.direct, true },
                             new Object[]{ DiskAccessMode.direct, false });
    }

    private DiskAccessMode originalDiskAccessMode;
    private WithProperties properties;

    @Before
    public void setCompactionParams()
    {
        originalDiskAccessMode = DatabaseDescriptor.getCompactionReadDiskAccessMode();
        DatabaseDescriptor.setCompactionReadDiskAccessMode(compactionReadDiskAccessMode);
        properties = new WithProperties().set(ALLOW_CURSOR_COMPACTION, useCursors);
    }

    @After
    public void restoreCompactionParams()
    {
        DatabaseDescriptor.setCompactionReadDiskAccessMode(originalDiskAccessMode);
        properties.close();
    }

    @AfterClass
    public static void teardown() throws IOException, InterruptedException, ExecutionException
    {
        TestHelper.teardown();
    }

    /**
     * Compacts the table to one sstable, by cursors or by iterators as the parameter says.
     */
    protected void majorCompact(ColumnFamilyStore cfs) throws Throwable
    {
        Injections.Counter cursors = newSourceCounter("cursor_compactions", "CompactionOperationCursor");
        Injections.Counter iterators = newSourceCounter("iterator_compactions", "CompactionOperationIterator");
        Injections.inject(cursors, iterators);
        try
        {
            cfs.forceMajorCompaction();
        }
        finally
        {
            Injections.deleteAll();
        }
        if (useCursors)
        {
            assertTrue(cursors.get() > 0);
        }
        else
        {
            assertEquals(0, cursors.get());
            assertTrue(iterators.get() > 0);
        }
    }

    private static Injections.Counter newSourceCounter(String name, String operation)
    {
        return Injections.newCounter(name)
                         .add(InvokePointBuilder.newInvokePoint()
                                                .onClass(CompactionTask.class, operation)
                                                .onMethod("initializeSource"))
                         .build();
    }
}
