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
package org.apache.cassandra.index.sai.plan;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.memory.TrieMemtableIndex;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.mockito.Mockito;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Checks that a row count estimate that fails, which the query planner uses to choose a plan, doesn't fail the query:
 * the planner then assumes that all the rows of the index match.
 */
public class EstimateFailureTest extends SAITester
{
    @Test
    public void testFailingMemtableEstimate() throws Throwable
    {
        // The failed assertions of the estimates, such as "Invalid order of range boundaries", are errors
        testFailingEstimate(true, TrieMemtableIndex.class, "estimateMatchingRowsCount",
                            "throw new java.lang.AssertionError(\"Injected failure!\", null);");
    }

    @Test
    public void testFailingSSTableEstimate() throws Throwable
    {
        testFailingEstimate(false, SegmentMetadata.class, "estimateNumRowsMatching",
                            "throw new java.lang.RuntimeException(\"Injected failure!\");");
    }

    @Test
    public void testDamagedMetadataFile() throws Throwable
    {
        testUnreadableMetadata(file -> {
            byte[] bytes = Files.readAllBytes(file);
            int position = positionOfFirstRowCount(bytes);
            assertEquals(1, bytes[position]);
            bytes[position] = 2;
            Files.write(file, bytes, StandardOpenOption.WRITE);
        });
    }

    @Test
    public void testDeletedMetadataFile() throws Throwable
    {
        testUnreadableMetadata(Files::delete);
    }

    /**
     * Changes the metadata file of an open index, which only reads the statistics of its terms again.
     */
    private void testUnreadableMetadata(ThrowingConsumer<Path> change) throws Throwable
    {
        expectEstimateFailures = true;
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        String index = createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        for (int i = 0; i < 100; i++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, i);
        flush();

        for (SSTableIndex sstableIndex : getIndexContext(index).getView())
        {
            IndexComponents.ForRead components = sstableIndex.usedPerIndexComponents();
            change.accept(components.get(components.metadataComponent()).file().toPath());
        }

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertRowCount(execute("SELECT pk FROM %s WHERE v < 10"), 10);
        assertRowCount(execute("SELECT pk FROM %s WHERE v = 10"), 1);
        assertEquals(100, plannedKeys(cfs, Operator.LT, 10), 0);
        assertTrue(estimateFailures(cfs) > 0);
    }

    /**
     * Finds the row count of the first histogram bucket, which comes after the magic number, 32 reserved bytes, two
     * strings, the number of buckets, the term and its point count.
     */
    private static int positionOfFirstRowCount(byte[] bytes)
    {
        byte[] magic = { 0x75, 0x7a, (byte) 0xd5, 0 };
        int position = 0;
        while (!Arrays.equals(magic, Arrays.copyOfRange(bytes, position, position + magic.length)))
            position++;
        position += magic.length + 32;
        position += 1 + bytes[position];
        position += 1 + bytes[position];
        position += Short.BYTES;
        position += 1 + bytes[position];
        return position + 1;
    }

    @Test
    public void testTimeoutBetweenSegments() throws Throwable
    {
        Assume.assumeFalse(QueryContext.DISABLE_TIMEOUT);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        for (int i = 0; i < 100; i++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, i);
        flush();
        // A build divides the index into segments of this many rows
        SegmentBuilder.updateLastValidSegmentRowId(9);
        try
        {
            createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(-1);
        }

        // The query times out at the first check, at the second one and so on, until the plan has no more checks
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        int timeouts = 0;
        while (isAbortedAfter(cfs, timeouts))
            timeouts++;
        assertTrue("Only " + timeouts + " checks", timeouts >= 10);
    }

    private static boolean isAbortedAfter(ColumnFamilyStore cfs, int allowedChecks)
    {
        ReadCommand timed = Mockito.mock(ReadCommand.class);
        AtomicInteger checks = new AtomicInteger();
        Mockito.when(timed.isAborted()).thenAnswer(invocation -> checks.incrementAndGet() > allowedChecks);
        try
        {
            plannedKeys(cfs, Operator.LT, 10, new QueryContext(timed));
            assertTrue("The plan ignored the timeout", checks.get() <= allowedChecks);
            return false;
        }
        catch (AbortedOperationException e)
        {
            return true;
        }
    }

    /**
     * Makes the row count estimates of the memtable or SSTable index fail, and checks that the queries still succeed,
     * with the right rows, and that the planner then assumes that all the rows of the index match.
     */
    private void testFailingEstimate(boolean memtable, Class<?> estimator, String method, String failure) throws Throwable
    {
        expectEstimateFailures = true;
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        int rows = 100;
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, i);
        if (!memtable)
            flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertEquals(10, plannedKeys(cfs, Operator.LT, 10), 1);
        assertRowCount(execute("SELECT pk FROM %s WHERE v < 10"), 10);
        assertEquals(0, estimateFailures(cfs));

        Injections.inject(Injections.newCustom("fail_estimate")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(estimator).onMethod(method))
                                    .add(ActionBuilder.newActionBuilder().actions().doAction(failure))
                                    .build());

        assertRowCount(execute("SELECT pk FROM %s WHERE v < 10"), 10);
        assertRowCount(execute("SELECT pk FROM %s WHERE v >= 10 AND v < 20"), 10);
        assertRowCount(execute("SELECT pk FROM %s WHERE v != 10"), rows - 1);
        assertRowCount(execute("SELECT pk FROM %s WHERE v = 10"), 1);
        assertEquals(rows, plannedKeys(cfs, Operator.LT, 10), 0);
        // The failures are counted, by the queries that recorded their table metrics
        assertTrue(estimateFailures(cfs) > 0);
    }

    /**
     * @return the number of keys the query planner expects the index to return for the given restriction on v
     */
    private static double plannedKeys(ColumnFamilyStore cfs, Operator op, int value)
    {
        return plannedKeys(cfs, op, value, new QueryContext());
    }

    private static double plannedKeys(ColumnFamilyStore cfs, Operator op, int value, QueryContext context)
    {
        ReadCommand command = Util.cmd(cfs).filterOn("v", op, value).build();
        QueryController controller = new QueryController(cfs,
                                                         command,
                                                         SAIUtil.currentVersion().onDiskFormat().indexFeatureSet(),
                                                         context,
                                                         null);
        try
        {
            Plan.RowsIteration plan = (Plan.RowsIteration) controller.buildPlan();
            Plan.KeysIteration keys = plan.firstNodeOfType(Plan.KeysIteration.class);
            assertNotNull(keys);
            return keys.expectedKeys();
        }
        finally
        {
            // releases the SSTable indexes the plan referenced
            controller.abort();
        }
    }
}
