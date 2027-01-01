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
package org.apache.cassandra.service.reads;

import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.codahale.metrics.Counter;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.LocalReadSizeTooLargeException;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.index.json.search.SlowRows;
import org.apache.cassandra.metrics.ClearableHistogram;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.service.StorageService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Rows that are read ahead of a search count when their reads end, and not when the search takes them.
 */
public class CountedRowsTest extends CQLTester
{
    private static final int ROWS = 40;

    @Before
    public void createRows()
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, v int)");
        for (int id = 0; id < ROWS; id++)
            execute("INSERT INTO %s (id, v) VALUES (?, ?)", id, id);
    }

    @After
    public void deleteInjections()
    {
        Injections.deleteAll();
    }

    private SinglePartitionReadCommand command(int id)
    {
        DecoratedKey key = getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(id));
        return SinglePartitionReadCommand.fullPartitionRead(currentTableMetadata(), 0, key);
    }

    @Test
    public void testRowsThatAreNotTaken() throws Throwable
    {
        SlowRows.inject();
        ClearableHistogram liveRows = (ClearableHistogram) getCurrentColumnFamilyStore().metric.liveScannedHistogram.tableOrKeyspaceHistogram();
        int ahead = Math.min(ROWS, 2 * RowReads.instance.executor.getMaximumPoolSize());
        // the first ones find out that the table is slow
        for (int taken : new int[]{ ROWS, 1 })
        {
            liveRows.clear();
            AtomicInteger read = new AtomicInteger();
            int[] next = { 0 };
            try (CountedRows counted = new CountedRows(parseReadCommand("SELECT * FROM %s"), read::incrementAndGet).begin();
                 RowReads.Rows rows = RowReads.instance.rows(currentTableMetadata().id, () -> next[0] == ROWS ? null : command(next[0]++), counted::read, () -> false))
            {
                for (int i = 0; i < taken; i++)
                    assertThat(rows.next(ROWS).hasRows()).isTrue();
                waitForAssert(() -> assertThat(read.get()).isEqualTo(taken == ROWS ? ROWS : ahead));
            }
            assertThat(liveRows.getCount()).isOne();
            assertThat(liveRows.getSnapshot().getMax()).isBetween((long) (taken == ROWS ? ROWS : ahead), 2L * ROWS);
        }
    }

    /**
     * Rows that are read ahead can be read after the one that passes a limit.
     */
    @Test
    public void testFailureIsCountedOnce()
    {
        for (int id = 1; id < 6; id++)
            execute("DELETE v FROM %s WHERE id = ?", id);
        int warnThreshold = StorageService.instance.getTombstoneWarnThreshold();
        int failureThreshold = StorageService.instance.getTombstoneFailureThreshold();
        Counter failures = getCurrentColumnFamilyStore().metric.tombstoneFailures;
        long before = failures.getCount();
        try (CountedRows counted = new CountedRows(parseReadCommand("SELECT * FROM %s"), () -> {}))
        {
            StorageService.instance.setTombstoneWarnThreshold(1);
            StorageService.instance.setTombstoneFailureThreshold(2);
            counted.read(command(1));
            counted.read(command(2));
            for (int id : new int[]{ 3, 4, 5 })
                assertThatThrownBy(() -> counted.read(command(id))).isInstanceOf(TombstoneOverwhelmingException.class);
        }
        finally
        {
            StorageService.instance.setTombstoneFailureThreshold(failureThreshold);
            StorageService.instance.setTombstoneWarnThreshold(warnThreshold);
        }
        assertThat(failures.getCount() - before).isOne();
    }

    /**
     * The thread that answers can be another one than the one that has found out.
     */
    @Test
    public void testEachThreadKnowsTheLimit()
    {
        ReadCommand command = parseReadCommand("SELECT * FROM %s");
        command.trackWarnings();
        boolean isEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        DataStorageSpec.LongBytesBound threshold = DatabaseDescriptor.getLocalReadSizeFailThreshold();
        DatabaseDescriptor.setReadThresholdsEnabled(true);
        DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(1));
        try (CountedRows counted = new CountedRows(command, () -> {}))
        {
            for (int id : new int[]{ 1, 2 })
            {
                MessageParams.reset();
                assertThatThrownBy(() -> counted.read(command(id))).isInstanceOf(LocalReadSizeTooLargeException.class);
                assertThat(MessageParams.copy()).containsKey(ParamType.LOCAL_READ_SIZE_FAIL);
            }
        }
        finally
        {
            MessageParams.reset();
            DatabaseDescriptor.setLocalReadSizeFailThreshold(threshold);
            DatabaseDescriptor.setReadThresholdsEnabled(isEnabled);
        }
    }

    /**
     * The table has the counts of a request when it ends.
     */
    @Test
    public void testReadThatEndsAfterTheRequest()
    {
        AtomicInteger read = new AtomicInteger();
        CountedRows counted = new CountedRows(parseReadCommand("SELECT * FROM %s"), read::incrementAndGet);
        assertThat(counted.read(command(1)).hasRows()).isTrue();
        counted.close();
        assertThat(counted.read(command(2)).hasRows()).isTrue();
        assertThat(read.get()).isOne();
    }
}
