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

import java.io.IOException;
import java.nio.file.Paths;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.assertj.core.description.Description;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.Schema;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests modifications to the Schema in the {@link CQLSSTableWriter} class while other Schema modifications are
 * occurring concurrently
 */
@RunWith(BMUnitRunner.class)
public class CQLSSTableWriterConcurrencyTest extends CQLTester
{
    private static final Logger LOGGER = LoggerFactory.getLogger(CQLSSTableWriterConcurrencyTest.class);
    private static final String CONCURRENT_TABLE = "concurrent_table";
    @Rule
    public TemporaryFolder tempFolder = new TemporaryFolder();

    @Test
    public void testConcurrentSchemaModification() throws InterruptedException, IOException
    {
        String schema = "CREATE TABLE %s ("
                        + "  k int PRIMARY KEY,"
                        + "  v1 text,"
                        + "  v2 int"
                        + ")";

        int nThreads = 20;
        ExecutorService pool = Executors.newFixedThreadPool(nThreads);
        CountDownLatch latch = new CountDownLatch(nThreads);
        AtomicInteger errorCount = new AtomicInteger();

        // Prepare all the variables required for the test
        String[] tableNames = new String[nThreads];
        String[] fullQueries = new String[nThreads];
        String[] insertStatements = new String[nThreads];
        File[] dataDirs = new File[nThreads];
        String baseDataDir = tempFolder.newFolder().getAbsolutePath();

        AtomicReference<String> errors = new AtomicReference<>("");
        for (int i = 0; i < nThreads; i++)
        {
            tableNames[i] = String.format("table_%02d", i);
            fullQueries[i] = String.format(schema, KEYSPACE + '.' + tableNames[i]);
            LOGGER.info(fullQueries[i]);

            if (i % 2 != 0)
            {
                // dataDir and insert statement are only needed for the CQLSSTableWriter class
                dataDirs[i] = new File(Paths.get(baseDataDir, KEYSPACE, tableNames[i]));
                assert dataDirs[i].tryCreateDirectories();
                insertStatements[i] = String.format("INSERT INTO %s.%s (k, v1, v2) VALUES (?, ?, ?)", KEYSPACE, tableNames[i]);
            }

            final int finalI = i;
            pool.submit(() -> {
                try
                {
                    latch.countDown();
                    latch.await();

                    // Invoke all schema modifications roughly at the same time
                    if (finalI % 2 == 0)
                    {
                        schemaChange(fullQueries[finalI]);
                        // If another thread modified the Schema without the proper synchronization, it's possible
                        // that the table metadata was swapped out and calling the Keyspace#getColumnFamilyStore
                        // method will produce an IllegalArgumentException
                        Schema.instance.getKeyspaceInstance(KEYSPACE).getColumnFamilyStore(tableNames[finalI]);
                    }
                    else
                    {
                        CQLSSTableWriter.builder()
                                        .inDirectory(dataDirs[finalI])
                                        .forTable(fullQueries[finalI])
                                        .withPartitioner(Murmur3Partitioner.instance)
                                        .using(insertStatements[finalI])
                                        .build();
                    }
                }
                catch (Throwable throwable)
                {
                    LOGGER.error("Error while processing element number {}", finalI, throwable);
                    errors.updateAndGet(s -> s + "\n" + throwable.getMessage());
                    errorCount.incrementAndGet();
                }
            });
        }

        pool.shutdown();
        assertThat(pool.awaitTermination(1, TimeUnit.MINUTES)).as("all schema changes finished").isTrue();
        int count = errorCount.get();
        assertThat(count).isEqualTo(0).describedAs(new Description()
        {
            public String value()
            {
                return String.format("Caught %d errors: %s", count, errors.get());
            }
        });
    }

    @Test
    @BMRule(name = "Create the table with another key type after the builder made its table definition",
            targetClass = "CQLSSTableWriter$Builder",
            targetMethod = "createTable",
            targetLocation = "AT EXIT",
            action = "org.apache.cassandra.io.sstable.CQLSSTableWriterConcurrencyTest.createTableWithBigintKey()")
    public void testTableCreatedConcurrentlyWithAnotherSchema() throws IOException
    {
        File dataDir = new File(Paths.get(tempFolder.newFolder().getAbsolutePath(), KEYSPACE, CONCURRENT_TABLE));
        assert dataDir.tryCreateDirectories();

        try (CQLSSTableWriter writer = CQLSSTableWriter.builder()
                                                       .inDirectory(dataDir)
                                                       .forTable(String.format("CREATE TABLE %s.%s (k int PRIMARY KEY, v int)", KEYSPACE, CONCURRENT_TABLE))
                                                       .withPartitioner(Murmur3Partitioner.instance)
                                                       .using(String.format("INSERT INTO %s.%s (k, v) VALUES (?, ?)", KEYSPACE, CONCURRENT_TABLE))
                                                       .build())
        {
            writer.addRow(1L, 1);
        }

        File[] dataFiles = dataDir.list(f -> f.name().endsWith('-' + SSTableFormat.Components.DATA.type.repr));
        assertThat(dataFiles).hasSize(1);
        Descriptor descriptor = Descriptor.fromFileWithComponent(dataFiles[0], false).left;
        SerializationHeader.Component header = (SerializationHeader.Component) descriptor.getMetadataSerializer()
                                                                                         .deserialize(descriptor, MetadataType.HEADER);
        assertThat(header.getKeyType()).isEqualTo(LongType.instance);
    }

    @SuppressWarnings("unused")
    public static void createTableWithBigintKey()
    {
        schemaChange(String.format("CREATE TABLE %s.%s (k bigint PRIMARY KEY, v int)", KEYSPACE, CONCURRENT_TABLE));
    }
}
