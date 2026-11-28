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
package org.apache.cassandra.schema;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.Int32Type;

import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class TableMetadataRefTest
{
    private static final String READER = "local-overrides-reader";

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testOverrideSetDuringReadOfEqualTable() throws Exception
    {
        // the schema holds an equal copy of the table the first override was set on
        TableMetadata table = table(0);
        assertOverrideSetDuringReadKept(table, table.unbuild().build());
    }

    @Test
    public void testOverrideSetDuringReadOfChangedTable() throws Exception
    {
        // the read finds the first override outdated
        assertOverrideSetDuringReadKept(table(0), table(10));
    }

    private static void assertOverrideSetDuringReadKept(TableMetadata initial, TableMetadata changed) throws Exception
    {
        AtomicReference<TableMetadata> published = new AtomicReference<>(initial);
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        TableMetadataRef ref = new TableMetadataRef(null, initial.keyspace, initial.name, initial.id)
        {
            @Override
            public TableMetadata get()
            {
                if (Thread.currentThread().getName().equals(READER))
                {
                    reading.countDown();
                    await(resume);
                }
                return published.get();
            }
        };

        ref.setLocalOverrides(initial.unbuild().crcCheckChance(0.25).build());
        published.set(changed);
        FutureTask<TableMetadata> read = new FutureTask<>(ref::getLocal);
        new Thread(read, READER).start();
        TableMetadata override = changed.unbuild().crcCheckChance(0.75).build();
        try
        {
            await(reading);
            ref.setLocalOverrides(override);
        }
        finally
        {
            resume.countDown();
        }
        read.get(1, TimeUnit.MINUTES);
        assertSame(override, ref.getLocal());
    }

    private static TableMetadata table(int defaultTimeToLive)
    {
        return TableMetadata.builder("ks", "tbl", TableId.fromLong(1))
                            .addPartitionKeyColumn("pk", Int32Type.instance)
                            .defaultTimeToLive(defaultTimeToLive)
                            .build();
    }

    private static void await(CountDownLatch latch)
    {
        try
        {
            assertTrue(latch.await(1, TimeUnit.MINUTES));
        }
        catch (InterruptedException e)
        {
            throw new AssertionError(e);
        }
    }
}
