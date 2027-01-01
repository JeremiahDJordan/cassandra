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

package org.apache.cassandra.cql3.validation.operations;

import java.util.List;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.exceptions.ReadFailureException;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.config.DataStorageSpec.DataStorageUnit.BYTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Reads of the coordinator's own data that pass a warn or failure threshold.
 */
public class LocalReadThresholdsTest extends CQLTester
{
    private static final String[] QUERIES = { "SELECT * FROM %s WHERE k = 0", "SELECT * FROM %s" };

    private boolean isTracking;
    private int tombstoneWarnThreshold;
    private int tombstoneFailureThreshold;
    private DataStorageSpec.LongBytesBound localReadWarnThreshold;
    private DataStorageSpec.LongBytesBound localReadFailThreshold;
    private DataStorageSpec.LongBytesBound rowIndexWarnThreshold;
    private DataStorageSpec.LongBytesBound rowIndexFailThreshold;
    private int columnIndexSize;
    private int columnIndexCacheSize;

    @Before
    public void setUpThresholds() throws Throwable
    {
        isTracking = DatabaseDescriptor.getReadThresholdsEnabled();
        tombstoneWarnThreshold = StorageService.instance.getTombstoneWarnThreshold();
        tombstoneFailureThreshold = StorageService.instance.getTombstoneFailureThreshold();
        localReadWarnThreshold = DatabaseDescriptor.getLocalReadSizeWarnThreshold();
        localReadFailThreshold = DatabaseDescriptor.getLocalReadSizeFailThreshold();
        rowIndexWarnThreshold = DatabaseDescriptor.getRowIndexReadSizeWarnThreshold();
        rowIndexFailThreshold = DatabaseDescriptor.getRowIndexReadSizeFailThreshold();
        columnIndexSize = DatabaseDescriptor.getColumnIndexSizeInKiB();
        columnIndexCacheSize = DatabaseDescriptor.getColumnIndexCacheSizeInKiB();

        DatabaseDescriptor.setReadThresholdsEnabled(true);
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH caching = {'keys': 'NONE'}");
    }

    @After
    public void restoreThresholds()
    {
        DatabaseDescriptor.setReadThresholdsEnabled(isTracking);
        StorageService.instance.setTombstoneFailureThreshold(tombstoneFailureThreshold);
        StorageService.instance.setTombstoneWarnThreshold(tombstoneWarnThreshold);
        DatabaseDescriptor.setLocalReadSizeWarnThreshold(localReadWarnThreshold);
        DatabaseDescriptor.setLocalReadSizeFailThreshold(localReadFailThreshold);
        DatabaseDescriptor.setRowIndexReadSizeWarnThreshold(rowIndexWarnThreshold);
        DatabaseDescriptor.setRowIndexReadSizeFailThreshold(rowIndexFailThreshold);
        DatabaseDescriptor.setColumnIndexSizeInKiB(columnIndexSize);
        DatabaseDescriptor.setColumnIndexCacheSizeInKiB(columnIndexCacheSize);
    }

    @Test
    public void testTombstones() throws Throwable
    {
        testTombstones(true);
    }

    @Test
    public void testTombstonesWithoutReadThresholds() throws Throwable
    {
        testTombstones(false);
    }

    private void testTombstones(boolean isTracking) throws Throwable
    {
        DatabaseDescriptor.setReadThresholdsEnabled(isTracking);
        insertRows();
        for (int c = 0; c < 15; c++)
            execute("DELETE FROM %s WHERE k = 0 AND c = ?", c);

        assertRowsWithoutWarning(5);
        StorageService.instance.setTombstoneWarnThreshold(5);
        assertRowsWithWarning(5, "tombstone");
        StorageService.instance.setTombstoneFailureThreshold(10);
        assertFailure();
    }

    @Test
    public void testLocalReadSize() throws Throwable
    {
        insertRows();
        DatabaseDescriptor.setLocalReadSizeFailThreshold(null);
        DatabaseDescriptor.setLocalReadSizeWarnThreshold(null);

        assertRowsWithoutWarning(20);
        DatabaseDescriptor.setLocalReadSizeWarnThreshold(new DataStorageSpec.LongBytesBound(1, BYTES));
        assertRowsWithWarning(20, "local_read_size_warn_threshold");
        DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(2, BYTES));
        assertFailure();
    }

    @Test
    public void testRowIndexSize() throws Throwable
    {
        Assume.assumeTrue(BigFormat.isSelected());

        // an index entry for each row
        DatabaseDescriptor.setColumnIndexCacheSizeInKiB(1 << 20);
        DatabaseDescriptor.setColumnIndexSizeInKiB(0);
        insertRows();
        flush();
        DatabaseDescriptor.setRowIndexReadSizeFailThreshold(null);
        DatabaseDescriptor.setRowIndexReadSizeWarnThreshold(null);

        assertRowsWithoutWarning(20);
        DatabaseDescriptor.setRowIndexReadSizeWarnThreshold(new DataStorageSpec.LongBytesBound(1, BYTES));
        assertRowsWithWarning(20, "row_index_read_size_warn_threshold");
        DatabaseDescriptor.setRowIndexReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(2, BYTES));
        assertFailure();
    }

    private void insertRows() throws Throwable
    {
        for (int c = 0; c < 20; c++)
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, ?)", c, c);
    }

    private void assertRowsWithoutWarning(int rows) throws Throwable
    {
        for (String query : QUERIES)
        {
            ResultSet result = executeNet(query);
            assertThat(result.all()).as(query).hasSize(rows);
            assertThat(result.getExecutionInfo().getWarnings()).as(query).isEmpty();
        }
    }

    private void assertRowsWithWarning(int rows, String text) throws Throwable
    {
        for (String query : QUERIES)
        {
            ResultSet result = executeNet(query);
            assertThat(result.all()).as(query).hasSize(rows);
            List<String> warnings = result.getExecutionInfo().getWarnings();
            assertThat(warnings).as(query).hasSize(1);
            assertThat(warnings.get(0)).as(query).contains(text);
        }
    }

    private void assertFailure()
    {
        for (String query : QUERIES)
            assertThatThrownBy(() -> executeNet(query)).as(query).isInstanceOf(ReadFailureException.class);
    }
}
