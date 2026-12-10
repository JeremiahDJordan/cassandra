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

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import com.google.common.base.Strings;
import com.google.common.collect.Iterables;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DataRateSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NonThrowingCloseable;
import org.apache.cassandra.utils.Throwables;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

// TODO this test is broken since UCS as some of the BM rules became irrelevant and target not existing locations
@RunWith(BMUnitRunner.class)
public class CompactionsBytemanTest extends CQLTester
{
    @Before
    public void setUp()
    {
        for (String ksname : Schema.instance.getKeyspaces())
        {
            for (ColumnFamilyStore cfs : Keyspace.open(ksname).getColumnFamilyStores())
                cfs.disableAutoCompaction();
        }
    }

    @After
    public void tearDown()
    {
        while (STARTED != null && STARTED.getQueueLength() > 0)
            STARTED.release();
        STARTED = null;

        while (PROCEED != null && PROCEED.getQueueLength() > 0)
            PROCEED.release();
        PROCEED = null;
    }

    /*
    Return false for the first time hasAvailableDiskSpace is called. i.e first SSTable is too big
    Create 5 SSTables. After compaction, there should be 2 left - 1 as the 9 SStables which were merged,
    and the other the SSTable that was 'too large' and failed the hasAvailableDiskSpace check
     */
    @Test
    @BMRules(rules = { @BMRule(name = "One SSTable too big for remaining disk space test",
    targetClass = "Directories",
    targetMethod = "hasDiskSpaceForCompactionsAndStreams",
    condition = "not flagged(\"done\")",
    action = "flag(\"done\"); return false;") } )
    public void testSSTableNotEnoughDiskSpaceForCompactionGetsDropped() throws Throwable
    {
        createLowGCGraceTable();
        final ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (int i = 0; i < 5; i++)
        {
            createPossiblyExpiredSSTable(cfs, false);
        }
        assertEquals(5, getCurrentColumnFamilyStore().getLiveSSTables().size());
        cfs.forceMajorCompaction(false);
        assertEquals(2, getCurrentColumnFamilyStore().getLiveSSTables().size());
        dropTable("DROP TABLE %s");
    }

    /*
    Always return false for hasAvailableDiskSpace. i.e node has no more space
    Create 2 expired SSTables and 1 long lived one. After compaction, there should only be 1 left,
    as the 2 expired ones would have been compacted away.
     */
    @Test
    @BMRules(rules = { @BMRule(name = "No disk space with expired SSTables test",
    targetClass = "Directories",
    targetMethod = "hasDiskSpaceForCompactionsAndStreams",
    action = "return false;") } )
    public void testExpiredSSTablesStillGetDroppedWithNoDiskSpace() throws Throwable
    {
        createLowGCGraceTable();
        final ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        createPossiblyExpiredSSTable(cfs, true);
        createPossiblyExpiredSSTable(cfs, true);
        createPossiblyExpiredSSTable(cfs, false);
        assertEquals(3, cfs.getLiveSSTables().size());
        Thread.sleep(TimeUnit.SECONDS.toMillis((long)1.5)); // give some time to expire.
        cfs.forceMajorCompaction(false);
        assertEquals(1, cfs.getLiveSSTables().size());
        dropTable("DROP TABLE %s");
    }

    /*
    Always return false for hasAvailableDiskSpace. i.e node has no more space
    Create 2 SSTables. Compaction will not succeed and will throw Runtime Exception
     */
    @Test(expected = RuntimeException.class)
    @BMRules(rules = { @BMRule(name = "No disk space with expired SSTables test",
    targetClass = "Directories",
    targetMethod = "hasDiskSpaceForCompactionsAndStreams",
    action = "return false;") } )
    public void testRuntimeExceptionWhenNoDiskSpaceForCompaction() throws Throwable
    {
        createLowGCGraceTable();
        final ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        createPossiblyExpiredSSTable(cfs, false);
        createPossiblyExpiredSSTable(cfs, false);
        cfs.forceMajorCompaction(false);
        dropTable("DROP TABLE %s");
    }

    @Test
    @BMRules(rules = { @BMRule(name = "Scrub output can't be started",
    targetClass = "CompactionAwareWriter",
    targetMethod = "switchCompactionWriter",
    action = "throw new RuntimeException(\"Not enough space\");") } )
    public void testScrubFailsWhenOutputCannotBeStarted() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        testScrubFailsWhenOutputFails("Not enough space");
    }

    @Test
    @BMRules(rules = { @BMRule(name = "Scrub output asserts when started",
    targetClass = "CompactionAwareWriter",
    targetMethod = "switchCompactionWriter",
    action = "throw new AssertionError(false);") } )
    public void testScrubFailsWhenStartingOutputAsserts() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        testScrubFailsWhenOutputFails("AssertionError: false");
    }

    @Test
    @BMRules(rules = { @BMRule(name = "Scrub output can't be written",
    targetClass = "SortedTableWriter",
    targetMethod = "addRow",
    condition = "Thread.currentThread().getName().startsWith(\"CompactionExecutor\")",
    action = "throw new java.io.IOException(\"No space left on device\");") } )
    public void testScrubFailsWhenOutputWriteFails() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        testScrubFailsWhenOutputFails("No space left on device");
    }

    @Test
    @BMRules(rules = { @BMRule(name = "Scrub output can't be marked",
    targetClass = "SortedTableWriter",
    targetMethod = "mark",
    condition = "Thread.currentThread().getName().startsWith(\"CompactionExecutor\")",
    action = "throw new org.apache.cassandra.io.FSWriteError(new java.io.IOException(\"Mark failed\"));") } )
    public void testScrubFailsWhenOutputMarkFails() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        testScrubFailsWhenOutputFails("Mark failed");
    }

    @Test
    @BMRules(rules = { @BMRule(name = "Scrubbed partition can't be read",
    targetClass = "SSTableIdentityIterator",
    targetMethod = "hasNext",
    condition = "Thread.currentThread().getName().startsWith(\"CompactionExecutor\") && $0.metadata().keyspace.equals(\"cql_test_keyspace\")",
    action = "throw new RuntimeException(\"Corrupt row\");"),
    @BMRule(name = "Scrub output can't be reset",
    targetClass = "SortedTableWriter",
    targetMethod = "resetAndTruncate",
    condition = "Thread.currentThread().getName().startsWith(\"CompactionExecutor\")",
    action = "throw new org.apache.cassandra.io.FSWriteError(new java.io.IOException(\"Truncate failed\"));") } )
    public void testScrubFailsWhenOutputResetFails() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        testScrubFailsWhenOutputFails("Truncate failed");
    }

    @Test
    @BMRules(rules = { @BMRule(name = "Scrub output index can't be written",
    targetClass = "StorageAttachedIndexWriter",
    targetMethod = "nextUnfilteredCluster",
    condition = "Thread.currentThread().getName().startsWith(\"CompactionExecutor\")",
    action = "throw new RuntimeException(\"Index write failed\");") } )
    public void testScrubFailsWhenOutputIndexWriteFails() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        testScrubFailsWhenOutputFails("Index write failed");
    }

    private void testScrubFailsWhenOutputFails(String message) throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (int k = 0; k < 10; k++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, k);
        flush();
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());

        assertThatThrownBy(() -> cfs.scrub(true, IScrubber.options().build(), 1)).hasStackTraceContaining(message);
        assertEquals(Collections.singleton(sstable), cfs.getLiveSSTables());
        assertEquals(10, execute("SELECT * FROM %s").size());
    }

    @Test
    @BMRule(name = "Pause the scrub while its data file reader has no buffer",
            targetClass = "RandomAccessReader",
            targetMethod = "reBufferAt",
            targetLocation = "AFTER INVOKE release",
            condition = "Thread.currentThread().getName().startsWith(\"CompactionExecutor\") && " +
                        "$0.getFile().path().contains(\"cql_test_keyspace\") && " +
                        "$0.bufferHolder instanceof org.apache.cassandra.io.util.LimitingRebufferer && !flagged(\"scrubPaused\")",
            action = "flag(\"scrubPaused\");\n" +
                     "org.apache.cassandra.db.compaction.CompactionsBytemanTest.STARTED.release();\n" +
                     "org.apache.cassandra.db.compaction.CompactionsBytemanTest.PROCEED.acquireUninterruptibly();")
    public void testScrubProgressWhileReadingDataFile() throws Throwable
    {
        testProgressWhileReadingDataFile(OperationType.SCRUB, () -> getCurrentColumnFamilyStore().scrub(true, IScrubber.options().build(), 1));
    }

    @Test
    @BMRule(name = "Pause the verify while its data file reader has no buffer",
            targetClass = "RandomAccessReader",
            targetMethod = "reBufferAt",
            targetLocation = "AFTER INVOKE release",
            condition = "Thread.currentThread().getName().startsWith(\"CompactionExecutor\") && " +
                        "$0.getFile().path().contains(\"cql_test_keyspace\") && " +
                        "$0.bufferHolder instanceof org.apache.cassandra.io.util.LimitingRebufferer && !flagged(\"verifyPaused\")",
            action = "flag(\"verifyPaused\");\n" +
                     "org.apache.cassandra.db.compaction.CompactionsBytemanTest.STARTED.release();\n" +
                     "org.apache.cassandra.db.compaction.CompactionsBytemanTest.PROCEED.acquireUninterruptibly();")
    public void testVerifyProgressWhileReadingDataFile() throws Throwable
    {
        testProgressWhileReadingDataFile(OperationType.VERIFY, () -> getCurrentColumnFamilyStore().verify(IVerifier.options().extendedVerification(true).build()));
    }

    private void testProgressWhileReadingDataFile(OperationType operationType, Callable<CompactionManager.AllSSTableOpStatus> operation) throws Throwable
    {
        STARTED = new Semaphore(0);
        PROCEED = new Semaphore(0);

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text) WITH compression = {'enabled': false}");
        String value = Strings.repeat("x", 1024);
        for (int k = 0; k < 200; k++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, value);
        flush();

        // the data file reader of an online scrub or verify is rate limited only when compaction throughput is limited
        DataRateSpec.LongBytesPerSecondBound throughput = DatabaseDescriptor.getRawConfig().compaction_throughput;
        DatabaseDescriptor.setCompactionThroughputMebibytesPerSec(1024);
        try
        {
            FutureTask<CompactionManager.AllSSTableOpStatus> task = new FutureTask<>(operation);
            try
            {
                new Thread(task).start();
                Util.spinAssertEquals(true, () -> task.isDone() || STARTED.availablePermits() > 0, 10);
                assertFalse(task.isDone());

                Map<String, String> progress = Iterables.getOnlyElement(Iterables.filter(CompactionManager.instance.getCompactions(),
                                                                                         c -> currentTable().equals(c.get(TableOperation.Progress.COLUMNFAMILY))));
                assertEquals(operationType.toString(), progress.get(TableOperation.Progress.OPERATION_TYPE));
                long completed = Long.parseLong(progress.get(TableOperation.Progress.COMPLETED));
                assertTrue(completed > 0 && completed <= Long.parseLong(progress.get(TableOperation.Progress.TOTAL)));
                CompactionManager.instance.active.estimatedRemainingWriteToDiskBytes();
            }
            finally
            {
                PROCEED.release();
            }
            assertEquals(CompactionManager.AllSSTableOpStatus.SUCCESSFUL, task.get(1, TimeUnit.MINUTES));
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().compaction_throughput = throughput;
        }
    }

    /*
    Always return false for hasDiskSpaceForCompactionsAndStreams. A garbage collection task has no compaction strategy,
    so it must still fail with the "Not enough space" error rather than a NullPointerException.
     */
    @Test
    @BMRules(rules = { @BMRule(name = "No disk space for garbage collection test",
    targetClass = "Directories",
    targetMethod = "hasDiskSpaceForCompactionsAndStreams",
    action = "return false;") } )
    public void testNotEnoughSpaceErrorWithoutCompactionStrategy() throws Throwable
    {
        createLowGCGraceTable();
        final ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        createPossiblyExpiredSSTable(cfs, false);
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        long abortedBefore = CompactionManager.instance.getMetrics().compactionsAborted.getCount();

        try (LifecycleTransaction txn = cfs.getTracker().tryModify(sstable, OperationType.GARBAGE_COLLECT))
        {
            AbstractCompactionTask task = CompactionTask.forGarbageCollection(cfs,
                                                                              txn,
                                                                              FBUtilities.nowInSeconds(),
                                                                              CompactionParams.TombstoneOption.ROW);
            task.execute(CompactionManager.instance.active);
            fail("Expected the garbage collection to fail for lack of disk space");
        }
        catch (RuntimeException e)
        {
            assertEquals(RuntimeException.class, e.getClass());
            assertTrue(e.getMessage(), e.getMessage().startsWith("Not enough space for compaction"));
            assertTrue(e.getMessage(), e.getMessage().contains("estimated sstables = 1,"));
        }

        assertEquals(abortedBefore + 1, CompactionManager.instance.getMetrics().compactionsAborted.getCount());
        assertEquals(Collections.singleton(sstable), cfs.getLiveSSTables());
        dropTable("DROP TABLE %s");
    }

    @Test
    @BMRule(name = "Delay background compaction task future check",
            targetClass = "CompactionManager",
            targetMethod = "submitBackground",
            targetLocation = "AT INVOKE java.util.concurrent.Future.isCancelled",
            condition = "!$cfs.getKeyspaceName().contains(\"system\")",
            action = "Thread.sleep(5000)")
    public void testCompactingCFCounting() throws Throwable
    {
        createTable("CREATE TABLE %s (k INT, c INT, v INT, PRIMARY KEY (k, c))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.enableAutoCompaction(true);

        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 0, 1, 1);
        Util.spinAssertEquals(true, () -> CompactionManager.instance.getOngoingBackgroundCompactionsCount() == 0, 5);
        Util.flush(cfs);

        Util.spinAssertEquals(true, () -> cfs.getCompactingSSTables().size() == 0, 5);
        FBUtilities.waitOnFuture(CompactionManager.instance.submitBackground(cfs));
        assertEquals(0, CompactionManager.instance.getOngoingBackgroundCompactionsCount());
    }

    static volatile String FAIL_COMPACTIONS_OF_TABLE;
    static final AtomicInteger FAILED_COMPACTIONS = new AtomicInteger();

    public static boolean failCompaction(String table)
    {
        if (!table.equals(FAIL_COMPACTIONS_OF_TABLE))
            return false;
        FAILED_COMPACTIONS.incrementAndGet();
        return true;
    }

    @Test
    @BMRule(name = "Fail compaction tasks",
            targetClass = "CompactionTask",
            targetMethod = "runMayThrow",
            targetLocation = "AT ENTRY",
            condition = "org.apache.cassandra.db.compaction.CompactionsBytemanTest.failCompaction($0.realm.getTableName())",
            action = "throw new java.lang.IllegalStateException(\"Injected compaction failure\")")
    public void testFailedBackgroundCompactionBacksOff() throws Throwable
    {
        createTable("CREATE TABLE %s (k INT, c INT, v INT, PRIMARY KEY (k, c)) WITH compaction = {'class':'UnifiedCompactionStrategy', 'num_shards':'1'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (int i = 0; i < 4; i++)
        {
            execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 0, i, i);
            Util.flush(cfs);
        }

        FAILED_COMPACTIONS.set(0);
        FAIL_COMPACTIONS_OF_TABLE = currentTable();
        try
        {
            cfs.enableAutoCompaction(false);
            Util.spinAssertEquals(true, () -> FAILED_COMPACTIONS.get() > 0, 5);
            FBUtilities.sleepQuietly(2000);
            // a check can still pick the SSTables between the failure and the start of the backoff
            assertTrue("Failed compactions: " + FAILED_COMPACTIONS.get(), FAILED_COMPACTIONS.get() <= 2);
        }
        finally
        {
            FAIL_COMPACTIONS_OF_TABLE = null;
        }

        // the compaction is retried when the backoff ends
        Util.spinAssertEquals(1, () -> cfs.getLiveSSTables().size(), (int) BackgroundCompactionRunner.FAILURE_BACKOFF_SECONDS + 10);
    }

    @Test
    @BMRule(name = "Pause the disk space check in a read of a compaction scanner",
            targetClass = "RandomAccessReader",
            targetMethod = "current",
            targetLocation = "AT ENTRY",
            condition = "Thread.currentThread().getName().equals(\"DiskSpaceCheck\") && !flagged(\"paused\")",
            action = "flag(\"paused\");\n" +
                     "org.apache.cassandra.db.compaction.CompactionsBytemanTest.STARTED.release();\n" +
                     "org.apache.cassandra.db.compaction.CompactionsBytemanTest.PROCEED.acquireUninterruptibly();")
    public void testDiskSpaceCheckWhileCompactionScannerCloses() throws Throwable
    {
        STARTED = new Semaphore(0);
        PROCEED = new Semaphore(0);

        createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        execute("INSERT INTO %s (k, v) VALUES (0, 0)");
        flush();
        Set<SSTableReader> sstables = cfs.getLiveSSTables();
        long nowInSec = FBUtilities.nowInSeconds();

        try (ISSTableScanner scanner = Iterables.getOnlyElement(sstables).getScanner();
             CompactionController controller = new CompactionController(cfs, sstables, cfs.gcBefore(nowInSec));
             CompactionIterator ci = new CompactionIterator(OperationType.COMPACTION, Collections.singletonList(scanner), controller, nowInSec, nextTimeUUID());
             NonThrowingCloseable operation = CompactionManager.instance.active.onOperationStart(ci.getOperation()))
        {
            Util.consume(ci);
            assertEquals(1, CompactionManager.instance.active.getTableOperations().size());
            FutureTask<Map<File, Long>> check = new FutureTask<>(CompactionManager.instance.active::estimatedRemainingWriteToDiskBytes);
            try
            {
                new Thread(check, "DiskSpaceCheck").start();
                Util.spinAssertEquals(true, () -> check.isDone() || STARTED.availablePermits() > 0, 10);

                // the compaction closes its scanner while the check may be reading the scanner's position
                scanner.close();
            }
            finally
            {
                PROCEED.release();
            }
            Map<File, Long> remainingWrites = check.get(1, TimeUnit.MINUTES);
            for (File directory : cfs.getDirectoriesForFiles(sstables))
                assertEquals(Long.valueOf(0), remainingWrites.get(directory));
        }
    }

    private void createPossiblyExpiredSSTable(final ColumnFamilyStore cfs, final boolean expired) throws Throwable
    {
        if (expired)
        {
            execute("INSERT INTO %s (id, val) values (1, 'expired') USING TTL 1");
            Thread.sleep(TimeUnit.SECONDS.toMillis((long)1.5));
        }
        else
        {
            execute("INSERT INTO %s (id, val) values (2, 'immortal')");
        }
        Util.flush(cfs);
    }

    private void createLowGCGraceTable(){
        createTable("CREATE TABLE %s (id int PRIMARY KEY, val text) with compaction = {'class':'SizeTieredCompactionStrategy', 'enabled': 'false'} AND gc_grace_seconds=0");
    }

    @Test
    @BMRule(name = "Stop all compactions",
    targetClass = "CompactionTask$CompactionOperation",
    targetMethod = "<init>",
    targetLocation = "AT INVOKE getCompactionAwareWriter",
    action = "$this.op.stop(org.apache.cassandra.db.compaction.TableOperation$StopTrigger.UNIT_TESTS)")
    public void testStopUserDefinedCompactionRepaired() throws Throwable
    {
        testStopCompactionRepaired((cfs) -> {
            Collection<Descriptor> files = cfs.getLiveSSTables().stream().map(s -> s.descriptor).collect(Collectors.toList());
            FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(cfs, files, CompactionManager.NO_GC));
        });
    }

    @Test
    @BMRule(name = "Stop all compactions",
    targetClass = "CompactionTask$CompactionOperation",
    targetMethod = "<init>",
    targetLocation = "AT INVOKE getCompactionAwareWriter",
    action = "$this.op.stop(org.apache.cassandra.db.compaction.TableOperation$StopTrigger.UNIT_TESTS)")
    public void testStopSubRangeCompactionRepaired() throws Throwable
    {
        testStopCompactionRepaired((cfs) -> {
            Collection<Range<Token>> ranges = Collections.singleton(new Range<>(cfs.getPartitioner().getMinimumToken(),
                                                                                cfs.getPartitioner().getMaximumToken()));
            CompactionManager.instance.forceCompactionForTokenRange(cfs, ranges);
        });
    }

    public void testStopCompactionRepaired(Consumer<ColumnFamilyStore> compactionRunner) throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k INT, c INT, v INT, PRIMARY KEY (k, c)) WITH COMPACTION={'class':'SizeTieredCompactionStrategy'}");
//        String table = createTable("CREATE TABLE %s (k INT, c INT, v INT, PRIMARY KEY (k, c))");
        ColumnFamilyStore cfs = Keyspace.open(CQLTester.KEYSPACE).getColumnFamilyStore(table);
        cfs.disableAutoCompaction();
        for (int i = 0; i < 5; i++)
        {
            for (int j = 0; j < 10; j++)
            {
                execute("insert into %s (k, c, v) values (?, ?, ?)", i, j, i*j);
            }
            Util.flush(cfs);
        }
        cfs.mutateRepaired(cfs.getLiveSSTables(), System.currentTimeMillis(), null, false);
        for (int i = 0; i < 5; i++)
        {
            for (int j = 0; j < 10; j++)
            {
                execute("insert into %s (k, c, v) values (?, ?, ?)", i, j, i*j);
            }
            Util.flush(cfs);
        }

        assertTrue(cfs.getTracker().getCompacting().isEmpty());
        assertTrue(CompactionManager.instance.active.getTableOperations().stream().noneMatch(h -> h.getProgress().metadata().equals(cfs.metadata)));

        try
        {
            compactionRunner.accept(cfs);
            fail("compaction should fail");
        }
        catch (RuntimeException t)
        {
            if (!Throwables.isCausedBy(t, CompactionInterruptedException.class::isInstance))
                throw t;
            //expected
        }

        assertTrue(cfs.getTracker().getCompacting().isEmpty());
        assertTrue(CompactionManager.instance.active.getTableOperations().stream().noneMatch(h -> h.getProgress().metadata().equals(cfs.metadata)));

    }

    static Semaphore STARTED;
    static Semaphore PROCEED;

    @Test
    @BMRule(name = "Delay compaction task execution",
            targetClass = "AbstractCompactionTask",
            targetMethod = "execute()",
            action = "org.apache.cassandra.db.compaction.CompactionsBytemanTest.STARTED.release();\n" +
                     "org.apache.cassandra.db.compaction.CompactionsBytemanTest.PROCEED.acquireUninterruptibly();")
    public void testCompactionReloadDoesNotLoseHistory() throws Throwable
    {
        STARTED = new Semaphore(0);
        PROCEED = new Semaphore(0);

        try
        {
            createTable("CREATE TABLE %s (k INT, c INT, v INT, PRIMARY KEY (k, c)) WITH COMPACTION={'class': 'UnifiedCompactionStrategy'}");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

            for (int i = 0; i < 4; ++i)
            {
                execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 0, 1, 1);
                cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            }

            // This is probably already started when we flushed the 4th sstable, but let's make sure.
            CompactionManager.instance.submitBackground(cfs);
            STARTED.acquireUninterruptibly();
            List<CompactionStrategyStatistics> statistics = cfs.getCompactionStrategy().getStatistics();
            assertEquals(1, statistics.size());
            assertEquals(1, statistics.get(0).aggregates().size());

            execute("ALTER TABLE %s WITH COMPACTION={'class': 'UnifiedCompactionStrategy', 'scaling_parameters': '4'}");
            statistics = cfs.getCompactionStrategy().getStatistics();
            assertEquals(1, statistics.size());
            assertEquals(1, statistics.get(0).aggregates().size());
        }
        finally
        {
            // allow the task to continue
            PROCEED.release();
            dropTable("DROP TABLE %s");
        }
    }

    @Test
    @BMRule(name = "Delay compaction task execution",
            targetClass = "AbstractCompactionTask",
            targetMethod = "execute()",
            action = "org.apache.cassandra.db.compaction.CompactionsBytemanTest.STARTED.release();\n" +
                     "org.apache.cassandra.db.compaction.CompactionsBytemanTest.PROCEED.acquireUninterruptibly();")
    public void testTotalCompactionsLCS() throws Throwable
    {
        testTotalCompactions("{'class': 'LeveledCompactionStrategy'}");
    }

    @BMRule(name = "Delay compaction task execution",
            targetClass = "AbstractCompactionTask",
            targetMethod = "execute()",
            action = "org.apache.cassandra.db.compaction.CompactionsBytemanTest.STARTED.release();\n" +
                     "org.apache.cassandra.db.compaction.CompactionsBytemanTest.PROCEED.acquireUninterruptibly();")
    @Test
    public void testTotalCompactionsSTCS() throws Throwable
    {
        testTotalCompactions("{'class': 'SizeTieredCompactionStrategy'}");
    }

    @Test
    @BMRule(name = "Delay compaction task execution",
            targetClass = "AbstractCompactionTask",
            targetMethod = "execute()",
            action = "org.apache.cassandra.db.compaction.CompactionsBytemanTest.STARTED.release();\n" +
                     "org.apache.cassandra.db.compaction.CompactionsBytemanTest.PROCEED.acquireUninterruptibly();")
    public void testTotalCompactionsUCS() throws Throwable
    {
        testTotalCompactions("{'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 1, 'base_shard_count': 1}");
    }

    private void testTotalCompactions(String compactionOption) throws Throwable
    {
        STARTED = new Semaphore(0);
        PROCEED = new Semaphore(0);

        try
        {
            createTable("CREATE TABLE %s (k INT, c INT, v INT, PRIMARY KEY (k, c)) WITH COMPACTION=" + compactionOption);
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            cfs.disableAutoCompaction();
            int numSSTables = 10;
            for (int i = 0; i < numSSTables; i++)
            {
                // Write more than one key to ensure overlap.
                execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", i, 1, 1);
                execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", i + 1, 1, 1);
                execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", i + 2, 1, 1);
                cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            }
            assertEquals(numSSTables, cfs.getLiveSSTables().size());

            cfs.enableAutoCompaction(false);
            STARTED.acquireUninterruptibly();
            assertEquals(1, cfs.getCompactionStrategy().getTotalCompactions());
        }
        finally
        {
            // allow the task to continue
            PROCEED.release();
            dropTable("DROP TABLE %s");
        }
    }

    @Test
    @BMRule(name = "The row with clustering 2 has an overflowed local expiration time",
    targetClass = "SortedTableScrubber$RowMergingSSTableIterator",
    targetMethod = "hasOverflowedLocalExpirationTimeRow",
    condition = "$1.clustering().size() == 1 && $1.clustering().bufferAt(0).equals(org.apache.cassandra.utils.ByteBufferUtil.bytes(2))",
    action = "return true;")
    public void testScrubDroppingRowsMarksOutputUnrepaired() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (int c = 1; c <= 3; c++)
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, ?)", c, c);
        flush();
        cfs.mutateRepaired(cfs.getLiveSSTables(), 1234, null, false);

        cfs.scrub(true, IScrubber.options().build(), 1);
        assertRows(execute("SELECT * FROM %s"), row(0, 1, 1), row(0, 3, 3));
        assertFalse(Iterables.getOnlyElement(cfs.getLiveSSTables()).isRepaired());
    }
}
