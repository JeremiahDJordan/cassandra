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
package org.apache.cassandra.io.sstable;


import java.util.List;

import com.google.common.io.Files;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class CQLSSTableWriterClientTest extends CQLSSTableWriterTest
{
    private File testDirectory;
    private IPartitioner oldPartitioner;

    @Before
    public void setup()
    {
        // setting this to true will execute a CQL query to table
        // and this path is not enabled in client mode
        verifyDataAfterLoading = false;

        this.testDirectory = new File(Files.createTempDir());
        DatabaseDescriptor.clientInitialization(true,
                                                () -> {
                                                    Config config = new Config();
                                                    config.data_file_directories = new String[]{ testDirectory.absolutePath() };
                                                    config.default_compaction = new ParameterizedClass("LeveledCompactionStrategy");
                                                    config.num_tokens = 1;
                                                    return config;
                                                });
        DatabaseDescriptor.setDataDirectories(new File[] { dataDir});
        CassandraRelevantProperties.FORCE_LOAD_LOCAL_KEYSPACES.setBoolean(true);
        oldPartitioner = DatabaseDescriptor.setPartitionerUnsafe(ByteOrderedPartitioner.instance);
        Keyspace.setInitialized();
        // the tests load their tables before CQLSSTableWriter initializes the metadata service for clients
        ClusterMetadataService.initializeForClients();
    }

    /**
     * A client whose configuration doesn't set storage_compatibility_mode writes the versions of the default mode of a
     * node (normally HCD_2) in HCD_1, HCD_2, CASSANDRA_5 and CASSANDRA_6, and those of NONE otherwise.
     */
    @Test
    public void testVersionsWithoutConfiguredMode() throws Exception
    {
        Assume.assumeFalse(CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION.isPresent());
        StorageCompatibilityMode mode = defaultModeForWrites();
        assertEquals(StorageCompatibilityMode.NONE, DatabaseDescriptor.getStorageCompatibilityMode());
        assertEquals(mode, DatabaseDescriptor.getStorageCompatibilityModeForWrites());

        assertWrittenVersions(dataDir, table, mode.isBefore(6) ? BigFormat.storageCompatibilityVersion(mode) : "pa",
                              BtiFormat.storageCompatibilityVersion(mode));
    }

    static void assertWrittenVersions(File dataDir, String table, String big, String bti) throws Exception
    {
        for (SSTableFormat<?, ?> format : List.of(BtiFormat.getInstance(), BigFormat.getInstance()))
        {
            File dir = new File(dataDir, format.name());
            assertTrue(dir.tryCreateDirectories());
            try (CQLSSTableWriter writer = CQLSSTableWriter.builder()
                                                           .inDirectory(dir)
                                                           .forTable("CREATE TABLE client_versions." + table + " (k int PRIMARY KEY, v int)")
                                                           .withFormat(format)
                                                           .using("INSERT INTO client_versions." + table + " (k, v) VALUES (?, ?)")
                                                           .build())
            {
                writer.addRow(1, 1);
            }
            String expected = BtiFormat.is(format) ? bti : big;
            File[] dataFiles = dir.tryList(file -> file.name().endsWith("Data.db"));
            assertTrue(dataFiles.length > 0);
            for (File dataFile : dataFiles)
                assertEquals(dataFile.toString(), expected, Descriptor.fromFile(dataFile).version.version);
        }
    }

    /**
     * A client whose configuration doesn't set storage_compatibility_mode limits expirations to 2038 only if the mode it
     * writes for is HCD_1.
     */
    @Test
    public void testMaxExpirationWithoutConfiguredMode()
    {
        assertEquals(defaultModeForWrites().isBefore(5) ? CellData.MAX_DELETION_TIME_2038_LEGACY_CAP : CellData.MAX_DELETION_TIME,
                     CellData.getVersionedMaxDeletiontionTime());
    }

    private static StorageCompatibilityMode defaultModeForWrites()
    {
        StorageCompatibilityMode mode = CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.getEnum(true, StorageCompatibilityMode.class);
        return mode == StorageCompatibilityMode.HCD_1 || mode == StorageCompatibilityMode.HCD_2
               || mode == StorageCompatibilityMode.CASSANDRA_5 || mode == StorageCompatibilityMode.CASSANDRA_6
               ? mode : StorageCompatibilityMode.NONE;
    }

    @After
    public void tearDown()
    {
        FileUtils.deleteRecursive(this.testDirectory);
        if (oldPartitioner != null)
            DatabaseDescriptor.setPartitionerUnsafe(oldPartitioner);
    }
}
