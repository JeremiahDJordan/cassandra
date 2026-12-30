/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.io.sstable.format;

import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;

import com.google.common.base.Throwables;
import com.google.common.collect.Iterables;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Tests that {@code crc_check_chance} applies to sstables without compression as it does to those with it.
 */
@RunWith(Parameterized.class)
public class SSTableChecksumTest extends CQLTester
{
    private static final int PARTITIONS = 50;

    private static final WithProperties PROPERTIES = new WithProperties().set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE,
                                                                              StorageCompatibilityMode.NONE.name());

    @Parameterized.Parameter
    public String formatName;

    @Parameterized.Parameter(1)
    public String compression;

    private SSTableFormat<?, ?> previousFormat;

    @Parameterized.Parameters(name = "{0} {1}")
    public static Collection<Object[]> parameters()
    {
        return Arrays.asList(new Object[]{ BigFormat.NAME, "{'enabled': false}" },
                             new Object[]{ BtiFormat.NAME, "{'enabled': false}" },
                             new Object[]{ BtiFormat.NAME, "{'class': 'NoopCompressor'}" },
                             new Object[]{ TrieTableFormat.NAME, "{'enabled': false}" },
                             new Object[]{ TrieTableFormat.NAME, "{'class': 'NoopCompressor'}" });
    }

    @AfterClass
    public static void restoreStorageCompatMode()
    {
        PROPERTIES.close();
    }

    @Before
    public void selectFormat()
    {
        previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get(formatName));
    }

    @After
    public void restoreFormat()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
    }

    @Test
    public void testDamagedValue() throws Throwable
    {
        SSTableReader sstable = writePartitions();
        assertVerified(sstable, true);
        testDamagedValue(sstable);
    }

    @Test
    public void testDamagedValueOfReopenedSSTable() throws Throwable
    {
        SSTableReader sstable = reopen(writePartitions());
        assertVerified(sstable, true);
        testDamagedValue(sstable);
    }

    private void testDamagedValue(SSTableReader sstable) throws Throwable
    {
        damageValue(sstable, 7);
        assertReadFails(7);

        setCrcCheckChance(0.0);
        assertVerified(sstable, false);
        assertRows(execute("SELECT v FROM %s WHERE pk = 7"), row(damagedValue(7)));

        setCrcCheckChance(1.0);
        assertReadFails(7);
    }

    @Test
    public void testDamagedValueIsNotCompacted() throws Throwable
    {
        SSTableReader sstable = writePartitions();
        damageValue(sstable, 7);
        assertCorrupt(assertThrows(Throwable.class, () -> getCurrentColumnFamilyStore().forceMajorCompaction()));
        assertEquals(Collections.singleton(sstable), getCurrentColumnFamilyStore().getLiveSSTables());
    }

    @Test
    public void testWithoutCrcFile() throws Throwable
    {
        SSTableReader sstable = writePartitions();
        if (sstable.compression)
            return;
        assertTrue(sstable.descriptor.fileFor(Components.CRC).tryDelete());
        sstable = reopen(sstable);
        assertVerified(sstable, false);
        assertPartitions();
        damageValue(sstable, 7);
        assertRows(execute("SELECT v FROM %s WHERE pk = 7"), row(damagedValue(7)));
    }

    @Test
    public void testVerifyAndScrub() throws Throwable
    {
        SSTableReader sstable = writePartitions();
        verify(sstable);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        try (LifecycleTransaction txn = cfs.getTracker().tryModify(sstable, OperationType.SCRUB);
             IScrubber scrubber = sstable.descriptor.getFormat().getScrubber(cfs, txn, new OutputHandler.LogOutput(), IScrubber.options().build()))
        {
            scrubber.scrub();
        }
        SSTableReader scrubbed = Iterables.getOnlyElement(cfs.getLiveSSTables());
        assertVerified(scrubbed, true);
        assertPartitions();

        damageValue(scrubbed, 7);
        assertThrows(RuntimeException.class, () -> verify(scrubbed));
    }

    private void verify(SSTableReader sstable) throws Throwable
    {
        try (IVerifier verifier = sstable.getVerifier(getCurrentColumnFamilyStore(), new OutputHandler.LogOutput(), false,
                                                      IVerifier.options().extendedVerification(true).build()))
        {
            verifier.verify();
        }
    }

    private SSTableReader writePartitions() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text) WITH compression = " + compression);
        disableCompaction();
        for (int pk = 0; pk < PARTITIONS; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, value(pk));
        flush();
        return Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
    }

    private void assertPartitions() throws Throwable
    {
        for (int pk = 0; pk < PARTITIONS; pk++)
            assertRows(execute("SELECT v FROM %s WHERE pk = ?", pk), row(value(pk)));
    }

    private static String value(int pk)
    {
        return "value-" + pk + '-' + "x".repeat(500);
    }

    private static String damagedValue(int pk)
    {
        return 'V' + value(pk).substring(1);
    }

    private static void damageValue(SSTableReader sstable, int pk) throws Throwable
    {
        File dataFile = sstable.descriptor.fileFor(Components.DATA);
        // each byte of the file as a char
        int position = new String(Files.readAllBytes(dataFile.toPath()), StandardCharsets.ISO_8859_1).indexOf(value(pk));
        assertTrue(position > 0);
        try (RandomAccessFile file = new RandomAccessFile(dataFile.toJavaIOFile(), "rw"))
        {
            file.seek(position);
            file.write('V');
        }
        dropCachedChunks();
    }

    private SSTableReader reopen(SSTableReader sstable)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Descriptor descriptor = sstable.descriptor;
        cfs.clearUnsafe();
        dropCachedChunks();
        SSTableReader reopened = SSTableReader.open(cfs, descriptor, descriptor.discoverComponents(), cfs.metadata);
        cfs.getTracker().addInitialSSTables(Collections.singleton(reopened));
        return reopened;
    }

    private void setCrcCheckChance(double chance)
    {
        alterTable("ALTER TABLE %s WITH crc_check_chance = " + chance);
        dropCachedChunks();
    }

    private static void dropCachedChunks()
    {
        if (ChunkCache.instance != null)
            ChunkCache.instance.clear();
    }

    /** Checks whether what readers with and without the chunk cache are given was checked. */
    private static void assertVerified(SSTableReader sstable, boolean isVerified)
    {
        for (boolean isScan : new boolean[]{ false, true })
        {
            Rebufferer reader = sstable.dfile.instantiateRebufferer(null, isScan, ReadPattern.RANDOM);
            try
            {
                Rebufferer.BufferHolder holder = reader.rebuffer(0);
                assertEquals(isVerified, holder.isCrcVerified());
                assertEquals(0, holder.offset());
                holder.release();
            }
            finally
            {
                reader.closeReader();
            }
        }
    }

    private void assertReadFails(int pk)
    {
        assertCorrupt(assertThrows(Throwable.class, () -> execute("SELECT v FROM %s WHERE pk = ?", pk)));
    }

    private static void assertCorrupt(Throwable failure)
    {
        assertTrue(Throwables.getStackTraceAsString(failure), Iterables.any(Throwables.getCausalChain(failure), t -> t instanceof CorruptSSTableException));
        assertFalse(Throwables.getStackTraceAsString(failure), failure instanceof AssertionError);
    }
}
