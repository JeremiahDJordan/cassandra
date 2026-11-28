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

package org.apache.cassandra.metrics;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import javax.management.MBeanServer;
import javax.management.ObjectName;

import com.codahale.metrics.Counter;
import com.codahale.metrics.Gauge;
import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Session;
import com.google.common.util.concurrent.Uninterruptibles;

import org.awaitility.Awaitility;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.service.EmbeddedCassandraService;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.cql3.CQLTester.assertRowsContains;
import static org.apache.cassandra.cql3.CQLTester.row;
import static org.apache.cassandra.utils.Throwables.maybeFail;
import static org.apache.cassandra.utils.Throwables.merge;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class TableMetricsTest
{
    private static Session session;

    private static final String KEYSPACE = "junit";
    private static final String TABLE = "tablemetricstest";
    private static final String TABLE_WITH_HISTOS_AGGR = "tablemetricstest_histo_aggr";
    private static final String COUNTER_TABLE = "tablemetricscountertest";
    private static final String TWCS_TABLE = "tablemetricstesttwcs";

    private static EmbeddedCassandraService cassandra;
    private static Cluster cluster;

    @BeforeClass
    public static void setup() throws ConfigurationException, IOException
    {
        CassandraRelevantProperties.SIZE_RECORDER_INTERVAL.setInt(0);
        CassandraRelevantProperties.VIRTUAL_KEYSPACE_SYSTEM_METRICS_ENABLED.setBoolean(true);
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            config.memtable_allocation_type = Config.MemtableAllocationType.offheap_objects;
            return config;
        });
        cassandra = ServerTestUtils.startEmbeddedCassandraService();

        cluster = Cluster.builder().addContactPoint("127.0.0.1").withPort(DatabaseDescriptor.getNativeTransportPort()).build();
        session = cluster.connect();

        session.execute(String.format("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 };", KEYSPACE));
        session.execute(String.format("CREATE TABLE IF NOT EXISTS %s.%s (id_c counter, id int, val text, PRIMARY KEY(id, val));", KEYSPACE, COUNTER_TABLE));
    }

    private ColumnFamilyStore recreateTable()
    {
        return recreateTable(TABLE);
    }

    private ColumnFamilyStore recreateTWCSTable()
    {
        session.execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, TWCS_TABLE));
        session.execute(String.format("CREATE TABLE IF NOT EXISTS %s.%s (id int, val1 text, val2 text, PRIMARY KEY(id, val1)) " +
                                      " WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'MINUTES', 'compaction_window_size': 1};",
                                      KEYSPACE, TWCS_TABLE));
        return ColumnFamilyStore.getIfExists(KEYSPACE, TWCS_TABLE);
    }

    private ColumnFamilyStore recreateTable(String table)
    {
        session.execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, table));
        session.execute(String.format("CREATE TABLE IF NOT EXISTS %s.%s (id int, val1 text, val2 text, PRIMARY KEY(id, val1));", KEYSPACE, table));
        return ColumnFamilyStore.getIfExists(KEYSPACE, table);
    }

    private void recreateExtensionTables(String keyspace)
    {
        session.execute(String.format("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 };", keyspace));

        session.execute(String.format("DROP TABLE IF EXISTS %s.%s", keyspace, TABLE));
        session.execute(String.format("CREATE TABLE IF NOT EXISTS %s.%s (id int, val1 text, val2 text, PRIMARY KEY(id, val1)) WITH extensions = {'HISTOGRAM_METRICS': '%s'};",
                                      keyspace, TABLE, TableMetrics.MetricsAggregation.INDIVIDUAL.asCQLString())); // this is also the default

        session.execute(String.format("DROP TABLE IF EXISTS %s.%s", keyspace, TABLE_WITH_HISTOS_AGGR));
        session.execute(String.format("CREATE TABLE IF NOT EXISTS %s.%s (id int, val1 text, val2 text, PRIMARY KEY(id, val1)) WITH extensions = {'HISTOGRAM_METRICS': '%s'};",
                                      keyspace, TABLE_WITH_HISTOS_AGGR, TableMetrics.MetricsAggregation.AGGREGATED.asCQLString()));
    }

    private void executeBatch(boolean isLogged, int distinctPartitions, int statementsPerPartition, String... tables)
    {
        if (tables == null || tables.length == 0)
        {
            tables = new String[]{ TABLE };
        }
        BatchStatement.Type batchType;

        if (isLogged)
        {
            batchType = BatchStatement.Type.LOGGED;
        }
        else
        {
            batchType = BatchStatement.Type.UNLOGGED;
        }

        BatchStatement batch = new BatchStatement(batchType);

        for (String table : tables)
            populateBatch(batch, table, distinctPartitions, statementsPerPartition);

        session.execute(batch);
    }

    private static void populateBatch(BatchStatement batch, String table, int distinctPartitions, int statementsPerPartition)
    {
        PreparedStatement ps = session.prepare(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (?, ?, ?);", KEYSPACE, table));

        for (int i = 0; i < distinctPartitions; i++)
        {
            for (int j = 0; j < statementsPerPartition; j++)
            {
                batch.add(ps.bind(i, j + "a", "b"));
            }
        }
    }

    private void checkWriteCounts(Keyspace keyspace, String table, long ksCount, long tableCount)
    {
        ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(table);

        // The table with its non-aggregated histograms will have individual table counts
        assertEquals(tableCount, cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount());
        assertEquals(tableCount, cfs.metric.writeLatency.tableOrKeyspaceMetric().latency.getCount());

        assertEquals(ksCount, keyspace.metric.coordinatorWriteLatency.getCount());
        assertEquals(ksCount, keyspace.metric.writeLatency.latency.getCount());
    }

    @Test
    public void testRegularStatementsExecuted()
    {
        String keyspaceName = "regularstatementsks";
        recreateExtensionTables(keyspaceName);

        Keyspace keyspace = Keyspace.open(keyspaceName);
        assertEquals(keyspace.metric.coordinatorWriteLatency.getCount(), 0);
        assertEquals(keyspace.metric.writeLatency.latency.getCount(), 0);

        int numRows = 10;

        checkWriteCounts(keyspace, TABLE, 0, 0);
        checkWriteCounts(keyspace, TABLE_WITH_HISTOS_AGGR, 0, 0);

        for (int i = 0; i < numRows; i++)
            session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (%d, '%s', '%s')", keyspaceName, TABLE, i, "val" + i, "val" + i));

        checkWriteCounts(keyspace, TABLE, numRows, numRows);
        checkWriteCounts(keyspace, TABLE_WITH_HISTOS_AGGR, numRows, numRows);

        for (int i = 0; i < numRows; i++)
            session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (%d, '%s', '%s')", keyspaceName, TABLE_WITH_HISTOS_AGGR, i, "val" + i, "val" + i));

        checkWriteCounts(keyspace, TABLE, numRows * 2, numRows);
        checkWriteCounts(keyspace, TABLE_WITH_HISTOS_AGGR, numRows * 2, numRows * 2);

        ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(TABLE);
        String table = keyspaceName + '.' + TABLE;
        assertRowsContains(cluster, session.execute("SELECT * FROM system_metrics.table_group"),
                row("org.apache.cassandra.metrics.Table.CoordinatorWriteLatency." + table, table, "timer",
                        String.valueOf(cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount())));
        assertRowsContains(cluster, session.execute("SELECT * FROM system_metrics.column_family_group"),
                row("org.apache.cassandra.metrics.ColumnFamily.CoordinatorWriteLatency." + table, table, "timer",
                        String.valueOf(cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount())));
    }

    @Test
    public void testMaxSSTableSize() throws Exception
    {
        ColumnFamilyStore cfs = recreateTable();
        assertEquals(0, cfs.metric.maxSSTableSize.getValue().longValue());

        for (int i = 0; i < 1000; i++)
        {
            session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (%d, '%s', '%s')", KEYSPACE, TABLE, i, "val" + i, "val" + i));
        }

        StorageService.instance.forceKeyspaceFlush(KEYSPACE);

        assertGreaterThan(cfs.metric.maxSSTableSize.getValue().doubleValue(), 0);

        assertRowsContains(cluster, session.execute("SELECT * FROM system_metrics.table_group"),
                row("org.apache.cassandra.metrics.Table.MaxSSTableSize.junit.tablemetricstest", "junit.tablemetricstest", "gauge",
                        String.valueOf(cfs.metric.maxSSTableSize.getValue())));
        assertRowsContains(cluster, session.execute("SELECT * FROM system_metrics.column_family_group"),
                row("org.apache.cassandra.metrics.ColumnFamily.MaxSSTableSize.junit.tablemetricstest", "junit.tablemetricstest", "gauge",
                        String.valueOf(cfs.metric.maxSSTableSize.getValue())));
    }

    @Test
    public void testViewSSTableIntervalTreeLatency() throws Exception
    {
        ColumnFamilyStore cfs = recreateTable();
        MBeanServer mbeanServer = ManagementFactory.getPlatformMBeanServer();
        // CNDB/HCD dashboards use these names, keep them as in DataStax main-4.0
        assertTrue(mbeanServer.isRegistered(new ObjectName("org.apache.cassandra.metrics:type=Table,keyspace=" + KEYSPACE +
                                                           ",scope=" + TABLE + ",name=ViewSSTableIntervalTreeLatency")));
        assertTrue(mbeanServer.isRegistered(new ObjectName("org.apache.cassandra.metrics:type=Keyspace,keyspace=" + KEYSPACE +
                                                           ",name=ViewSSTableIntervalTreeLatency")));

        long tableCount = cfs.metric.viewSSTableIntervalTree.tableOrKeyspaceMetric().latency.getCount();
        long keyspaceCount = cfs.keyspace.metric.viewSSTableIntervalTree.latency.getCount();

        session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (1, 'val1', 'val1')", KEYSPACE, TABLE));
        StorageService.instance.forceKeyspaceFlush(KEYSPACE, TABLE);

        // flushing adds the new sstable to the View's interval tree
        assertEquals(1, cfs.getLiveSSTables().size());
        assertGreaterThan(cfs.metric.viewSSTableIntervalTree.tableOrKeyspaceMetric().latency.getCount(), tableCount);
        assertGreaterThan(cfs.keyspace.metric.viewSSTableIntervalTree.latency.getCount(), keyspaceCount);
    }

    @Test
    public void testMaxSSTableDuration() throws Exception
    {
        ColumnFamilyStore cfs = recreateTWCSTable();
        assertEquals(0, cfs.metric.maxSSTableDuration.getValue().longValue());

        session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (%d, '%s', '%s')", KEYSPACE, TWCS_TABLE, 1, "val1", "val1"));
        Uninterruptibles.sleepUninterruptibly(10, TimeUnit.SECONDS);
        session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (%d, '%s', '%s')", KEYSPACE, TWCS_TABLE, 2, "val2", "val2"));

        StorageService.instance.forceKeyspaceFlush(KEYSPACE);

        assertGreaterThan(cfs.metric.maxSSTableDuration.getValue().doubleValue(), 0);

        assertRowsContains(cluster, session.execute("SELECT * FROM system_metrics.table_group"),
                row("org.apache.cassandra.metrics.Table.MaxSSTableDuration.junit.tablemetricstesttwcs", "junit.tablemetricstesttwcs", "gauge",
                        String.valueOf(cfs.metric.maxSSTableDuration.getValue())));
        assertRowsContains(cluster, session.execute("SELECT * FROM system_metrics.column_family_group"),
                row("org.apache.cassandra.metrics.ColumnFamily.MaxSSTableDuration.junit.tablemetricstesttwcs", "junit.tablemetricstesttwcs", "gauge",
                        String.valueOf(cfs.metric.maxSSTableDuration.getValue())));
    }

    @Test
    public void testRowsMutatedCounter()
    {
        ColumnFamilyStore cfs = recreateTable();
        assertEquals(0, cfs.metric.totalRowsMutated.getCount());

        // Each INSERT touches exactly one row
        session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (1, 'a', 'b')", KEYSPACE, TABLE));
        assertEquals(1, cfs.metric.totalRowsMutated.getCount());

        session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (2, 'c', 'd')", KEYSPACE, TABLE));
        assertEquals(2, cfs.metric.totalRowsMutated.getCount());

        // Batch of 3 rows — counter should jump by 3
        executeBatch(false, 3, 1);
        assertEquals(5, cfs.metric.totalRowsMutated.getCount());

        assertMetricRows("TotalRowsMutated", cfs.metric.totalRowsMutated);
    }

    @Test
    public void testRowsReadCounter()
    {
        ColumnFamilyStore cfs = recreateTable();
        assertEquals(0, cfs.metric.totalRowsRead.getCount());

        // Seed some rows
        for (int i = 0; i < 5; i++)
            session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (%d, 'v%d', 'x')", KEYSPACE, TABLE, i, i));

        // Full-table scan should touch all 5 rows
        session.execute(String.format("SELECT * FROM %s.%s", KEYSPACE, TABLE));
        assertEquals(5, cfs.metric.totalRowsRead.getCount());

        // Single-partition read touches 1 row
        session.execute(String.format("SELECT * FROM %s.%s WHERE id = 0", KEYSPACE, TABLE));
        assertEquals(6, cfs.metric.totalRowsRead.getCount());

        assertMetricRows("TotalRowsRead", cfs.metric.totalRowsRead);
    }

    private void assertMetricRows(String metricName, Counter counter)
    {
        assertRowsContains(cluster, session.execute("SELECT * FROM system_metrics.table_group"),
                           row("org.apache.cassandra.metrics.Table." + metricName + ".junit.tablemetricstest",
                               "junit.tablemetricstest",
                               "counter",
                               String.valueOf(counter.getCount())));
        assertRowsContains(cluster, session.execute("SELECT * FROM system_metrics.column_family_group"),
                           row("org.apache.cassandra.metrics.ColumnFamily." + metricName + ".junit.tablemetricstest",
                               "junit.tablemetricstest",
                               "counter",
                               String.valueOf(counter.getCount())));
    }

    @Test
    public void testRowsMutatedPerWriteHistogram()
    {
        ColumnFamilyStore cfs = recreateTable();
        assertEquals(0, cfs.metric.rowsMutatedPerWriteHistogram.tableOrKeyspaceHistogram().getCount());

        session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (1, 'a', 'b')", KEYSPACE, TABLE));
        session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (1, 'c', 'd')", KEYSPACE, TABLE));

        assertEquals(2, cfs.metric.rowsMutatedPerWriteHistogram.tableOrKeyspaceHistogram().getCount());
        assertGreaterThan(cfs.metric.rowsMutatedPerWriteHistogram.tableOrKeyspaceHistogram().getSnapshot().getMax(), 0);

        String histogramMedian = Double.toString(cfs.metric.rowsMutatedPerWriteHistogram.tableOrKeyspaceHistogram().getSnapshot().getMedian());

        assertRowsContains(cluster, session.execute("SELECT * FROM system_metrics.table_group"),
                           row("org.apache.cassandra.metrics.Table.RowsMutatedPerWriteHistogram.junit.tablemetricstest",
                               "junit.tablemetricstest",
                               "histogram",
                               histogramMedian));
        assertRowsContains(cluster, session.execute("SELECT * FROM system_metrics.column_family_group"),
                           row("org.apache.cassandra.metrics.ColumnFamily.RowsMutatedPerWriteHistogram.junit.tablemetricstest",
                               "junit.tablemetricstest",
                               "histogram",
                               histogramMedian));
    }

    @Test
    public void testPreparedStatementsExecuted()
    {
        String keyspaceName = "preparedstatementsks";
        recreateExtensionTables(keyspaceName);

        Keyspace keyspace = Keyspace.open(keyspaceName);
        assertEquals(keyspace.metric.coordinatorWriteLatency.getCount(), 0);
        assertEquals(keyspace.metric.writeLatency.latency.getCount(), 0);

        int numRows = 10;

        checkWriteCounts(keyspace, TABLE, 0, 0);
        checkWriteCounts(keyspace, TABLE_WITH_HISTOS_AGGR, 0, 0);

        PreparedStatement metricsStatement = session.prepare(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (?, ?, ?)", keyspaceName, TABLE));
        for (int i = 0; i < numRows; i++)
            session.execute(metricsStatement.bind(i, "val" + i, "val" + i));

        checkWriteCounts(keyspace, TABLE, numRows, numRows);
        checkWriteCounts(keyspace, TABLE_WITH_HISTOS_AGGR, numRows, numRows);

        metricsStatement = session.prepare(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (?, ?, ?)", keyspaceName, TABLE_WITH_HISTOS_AGGR));
        for (int i = 0; i < numRows; i++)
            session.execute(metricsStatement.bind(i, "val" + i, "val" + i));

        checkWriteCounts(keyspace, TABLE, numRows * 2, numRows);
        checkWriteCounts(keyspace, TABLE_WITH_HISTOS_AGGR, numRows * 2, numRows * 2);
    }

    @Test
    public void testAlterTable()
    {
        // First create a table with aggregated histograms, then alter it to individual histograms, check the counts
        String keyspaceName = "altertableks";
        recreateExtensionTables(keyspaceName);
        Keyspace keyspace = Keyspace.open(keyspaceName);

        try
        {
            int numRows = 10;
            long ksCount = keyspace.metric.coordinatorWriteLatency.getCount();

            checkWriteCounts(keyspace, TABLE_WITH_HISTOS_AGGR, ksCount, ksCount);

            for (int i = 0; i < numRows; i++)
                session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (%d, '%s', '%s')", keyspace.getName(), TABLE_WITH_HISTOS_AGGR, i, "val" + i, "val" + i));

            // counts are the same as the keyspace since it is aggregated
            checkWriteCounts(keyspace, TABLE_WITH_HISTOS_AGGR, ksCount + numRows, ksCount + numRows);

            session.execute(String.format("ALTER TABLE %s.%s WITH extensions = {'HISTOGRAM_METRICS': '%s'};", keyspace.getName(), TABLE_WITH_HISTOS_AGGR, TableMetrics.MetricsAggregation.INDIVIDUAL.asCQLString()));

            for (int i = 0; i < numRows; i++)
                session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (%d, '%s', '%s')", keyspace.getName(), TABLE_WITH_HISTOS_AGGR, i, "val" + i, "val" + i));

            // Now we should find individual histograms counts for the table
            checkWriteCounts(keyspace, TABLE_WITH_HISTOS_AGGR, ksCount + numRows * 2, numRows);
        }
        finally
        {
            session.execute(String.format("DROP TABLE %s.%s", keyspace.getName(), TABLE_WITH_HISTOS_AGGR));
        }
    }


    @Test
    public void testLoggedPartitionsPerBatch()
    {
        ColumnFamilyStore cfs = recreateTable();
        assertEquals(0, cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount());
        assertEquals(0.0, cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getMeanRate(), 0.0);

        executeBatch(true, 10, 2);
        assertEquals(1, cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount());

        executeBatch(true, 20, 2);
        assertEquals(2, cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount()); // 2 for previous batch and this batch
        assertGreaterThan(cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getMeanRate(), 0);
    }

    @Test
    public void testLoggedPartitionsPerBatchMultiTable()
    {
        ColumnFamilyStore first = recreateTable();
        assertEquals(0, first.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount());
        assertEquals(0.0, first.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getMeanRate(), 0.0);

        ColumnFamilyStore second = recreateTable(TABLE + "_second");
        assertEquals(0, second.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount());
        assertEquals(0.0, second.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getMeanRate(), 0.0);

        executeBatch(true, 10, 2, TABLE, TABLE + "_second");
        assertEquals(1, first.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount());
        assertEquals(1, second.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount());

        executeBatch(true, 20, 2, TABLE, TABLE + "_second");
        assertEquals(2, first.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount()); // 2 for previous batch and this batch
        assertEquals(2, second.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount()); // 2 for previous batch and this batch
        assertGreaterThan(first.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getMeanRate(), 0);
        assertGreaterThan(second.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getMeanRate(), 0);
    }

    @Test
    public void testUnloggedPartitionsPerBatch()
    {
        ColumnFamilyStore cfs = recreateTable();
        assertEquals(0, cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount());
        assertEquals(0.0, cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getMeanRate(), 0.0);

        executeBatch(false, 5, 3);
        assertEquals(1, cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount());

        executeBatch(false, 25, 2);
        assertEquals(2, cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount()); // 2 for previous batch and this batch
        assertGreaterThan(cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getMeanRate(), 0);
    }

    @Test
    public void testUnloggedPartitionsPerBatchMultiTable()
    {
        ColumnFamilyStore first = recreateTable();
        assertEquals(0, first.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount());
        assertEquals(0.0, first.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getMeanRate(), 0.0);

        ColumnFamilyStore second = recreateTable(TABLE + "_second");
        assertEquals(0, second.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount());
        assertEquals(0.0, second.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getMeanRate(), 0.0);

        executeBatch(false, 5, 3, TABLE, TABLE + "_second");
        assertEquals(1, first.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount());

        executeBatch(false, 25, 2, TABLE, TABLE + "_second");
        assertEquals(2, first.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount()); // 2 for previous batch and this batch
        assertEquals(2, second.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount()); // 2 for previous batch and this batch
        assertGreaterThan(first.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getMeanRate(), 0);
        assertGreaterThan(second.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getMeanRate(), 0);
    }

    @Test
    public void testCounterStatement()
    {
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(KEYSPACE, COUNTER_TABLE);
        assertEquals(0, cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount());
        assertEquals(0.0, cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getMeanRate(), 0.0);
        session.execute(String.format("UPDATE %s.%s SET id_c = id_c + 1 WHERE id = 1 AND val = 'val1'", KEYSPACE, COUNTER_TABLE));
        assertEquals(1, cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount());
        assertGreaterThan(cfs.metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getMeanRate(), 0);
    }

    @Test
    public void testGlobalMemtableDataSizeIsSumOfTables()
    {
        final String secondTable = TABLE + "_second";
        ColumnFamilyStore first = recreateTable();
        ColumnFamilyStore second = recreateTable(secondTable);
        String value = "x".repeat(1024);
        for (String table : new String[]{ TABLE, secondTable })
        {
            PreparedStatement ps = session.prepare(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (?, ?, ?)", KEYSPACE, table));
            for (int i = 0; i < 100; i++)
                session.execute(ps.bind(i, "a", value));
        }

        assertGreaterThan(first.metric.memtableOnHeapDataSize.getValue(), 0);
        assertGreaterThan(second.metric.memtableOffHeapDataSize.getValue(), 0);

        Iterable<ColumnFamilyStore> allCfs = ColumnFamilyStore.all();
        try (CompactionManager.CompactionPauser globalPause = CompactionManager.instance.pauseGlobalCompaction();
             CompactionManager.CompactionPauser strategiesPause = pauseAllCompactionStrategies(allCfs))
        {
            CompactionManager.instance.waitForCessation(allCfs, sstable -> true);

            assertNotEquals("on-heap and off-heap usage must differ to tell the gauges apart",
                            sumOfTables(m -> m.memtableOnHeapDataSize),
                            sumOfTables(m -> m.memtableOffHeapDataSize));
            assertGlobalIsSumOfTables("MemtableOnHeapDataSize", m -> m.memtableOnHeapDataSize);
            assertGlobalIsSumOfTables("MemtableOffHeapDataSize", m -> m.memtableOffHeapDataSize);
        }
    }

    private static void assertGlobalIsSumOfTables(String name, Function<TableMetrics, Gauge<Long>> perTable)
    {
        Gauge<?> global = CassandraMetricsRegistry.Metrics.getGauges().get(String.format("org.apache.cassandra.metrics.Table.%s.all", name));
        assertNotNull(String.format("global gauge %s is not registered", name), global);
        assertEquals(String.format("global %s must equal the sum of per-table values", name),
                     sumOfTables(perTable),
                     ((Number) global.getValue()).longValue());
    }

    private static long sumOfTables(Function<TableMetrics, Gauge<Long>> perTable)
    {
        long total = 0;
        for (ColumnFamilyStore cfs : ColumnFamilyStore.all())
            for (ColumnFamilyStore store : cfs.concatWithIndexes())
                total += perTable.apply(store.metric).getValue();
        return total;
    }

    /**
     * Pauses compaction strategies for all given ColumnFamilyStores.
     * Pattern matches {@link ColumnFamilyStore#pauseCompactionStrategies}.
     */
    private static CompactionManager.CompactionPauser pauseAllCompactionStrategies(Iterable<ColumnFamilyStore> toPause)
    {
        ArrayList<ColumnFamilyStore> successfullyPaused = new ArrayList<>();
        try
        {
            for (ColumnFamilyStore cfs : toPause)
            {
                successfullyPaused.ensureCapacity(successfullyPaused.size() + 1); // to avoid OOM after pausing the strategies
                cfs.getCompactionStrategy().pause();
                successfullyPaused.add(cfs);
            }
            return () -> maybeFail(resumeAll(null, toPause));
        }
        catch (Throwable t)
        {
            resumeAll(t, successfullyPaused);
            throw t;
        }
    }

    private static Throwable resumeAll(Throwable accumulate, Iterable<ColumnFamilyStore> cfss)
    {
        for (ColumnFamilyStore cfs : cfss)
        {
            try
            {
                cfs.getCompactionStrategy().resume();
            }
            catch (Throwable t)
            {
                accumulate = merge(accumulate, t);
            }
        }
        return accumulate;
    }

    private static void assertGreaterThan(double actual, double expectedLessThan)
    {
        assertTrue("Expected " + actual + " > " + expectedLessThan, actual > expectedLessThan);
    }

    @Test
    public void testMetricsCleanupOnDrop()
    {
        String tableName = TABLE + "_metrics_cleanup";
        CassandraMetricsRegistry registry = CassandraMetricsRegistry.Metrics;
        Supplier<Stream<String>> metrics = () -> registry.getNames().stream().filter(m -> m.contains(tableName));

        // no metrics before creating
        assertEquals(0, metrics.get().count());

        recreateTable(tableName);
        // some metrics
        assertTrue(metrics.get().count() > 0);

        session.execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, tableName));
        // no metrics after drop
        assertEquals(metrics.get().collect(Collectors.joining(",")), 0, metrics.get().count());
    }

    @Test
    public void testViewMetricsCleanupOnDrop()
    {
        String tableName = TABLE + "_2_metrics_cleanup";
        String viewName = TABLE + "_materialized_view_cleanup";
        CassandraMetricsRegistry registry = CassandraMetricsRegistry.Metrics;
        Supplier<Stream<String>> metrics = () -> registry.getNames().stream().filter(m -> m.contains(viewName));

        // no metrics before creating
        assertEquals(0, metrics.get().count());

        recreateTable(tableName);
        session.execute(String.format("CREATE MATERIALIZED VIEW %s.%s AS SELECT id,val1 FROM %s.%s WHERE id IS NOT NULL AND val1 IS NOT NULL PRIMARY KEY (id,val1);", KEYSPACE, viewName, KEYSPACE, tableName));
        // some metrics
        assertTrue(metrics.get().count() > 0);

        session.execute(String.format("DROP MATERIALIZED VIEW IF EXISTS %s.%s;", KEYSPACE, viewName));
        // no metrics after drop
        assertEquals(metrics.get().collect(Collectors.joining(",")), 0, metrics.get().count());
    }

    @Test
    public void testEstimatedPartitionCount() throws InterruptedException
    {
        long prevPeriod = TableMetrics.ESTIMATED_PARTITION_COUNT_CACHE_PERIOD_SECONDS;
        try
        {
            // The gauge takes its period when the table is created. UCS also reads the gauge, so these checks
            // never assume when a period started. The first part uses a period longer than the test, the second
            // only waits for a refresh.
            TableMetrics.ESTIMATED_PARTITION_COUNT_CACHE_PERIOD_SECONDS = TimeUnit.HOURS.toSeconds(1);
            doTestEstimatedPartitionCount();
            TableMetrics.ESTIMATED_PARTITION_COUNT_CACHE_PERIOD_SECONDS = 1;
            doTestEstimatedPartitionCountRefresh();
        }
        finally
        {
            TableMetrics.ESTIMATED_PARTITION_COUNT_CACHE_PERIOD_SECONDS = prevPeriod;
        }
    }

    private void doTestEstimatedPartitionCount()
    {
        ColumnFamilyStore cfs = recreateTable();
        assertEquals(0L, cfs.metric.estimatedPartitionCount.getValue().longValue());
        assertEquals(0L, cfs.metric.estimatedPartitionCountInSSTablesCached.getValue().longValue());

        int partitionCount = 10;
        int numRows = 100;

        for (int i = 0; i < numRows; i++)
            session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (%d, '%s', '%s')", KEYSPACE, TABLE, i % partitionCount, "val" + i, "val" + i));

        assertEquals(partitionCount, cfs.metric.estimatedPartitionCount.getValue().longValue());
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertEquals(partitionCount, cfs.metric.estimatedPartitionCount.getValue().longValue());

        // The cached count was loaded before the flush and is kept for the whole period.
        assertEquals(0L, cfs.metric.estimatedPartitionCountInSSTablesCached.getValue().longValue());

        for (int i = 0; i < numRows; i++)
            session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (%d, '%s', '%s')", KEYSPACE, TABLE, i % partitionCount, "val" + i, "val" + i));

        assertEquals(0L, cfs.metric.estimatedPartitionCountInSSTablesCached.getValue().longValue());

        // The answer below is incorrect but what the metric currently returns.
        assertEquals(partitionCount * 2, cfs.metric.estimatedPartitionCount.getValue().longValue());
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        // Recalculation for the new sstable set will correct it.
        assertEquals(partitionCount, cfs.metric.estimatedPartitionCount.getValue().longValue());
    }

    private void doTestEstimatedPartitionCountRefresh()
    {
        ColumnFamilyStore cfs = recreateTable();
        assertEquals(0L, cfs.metric.estimatedPartitionCountInSSTablesCached.getValue().longValue());

        int partitionCount = 10;
        for (int i = 0; i < partitionCount; i++)
            session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (%d, '%s', '%s')", KEYSPACE, TABLE, i, "val" + i, "val" + i));
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);

        // With a one second period the cached count catches up with the flushed sstable.
        Awaitility.await()
                  .atMost(10, TimeUnit.SECONDS)
                  .untilAsserted(() -> assertEquals(partitionCount, (long) cfs.metric.estimatedPartitionCountInSSTablesCached.getValue()));
    }

    @Test
    public void testWriteRequestsCounter()
    {
        ColumnFamilyStore cfs = recreateTable();

        // Verify initial state
        assertEquals(0, cfs.metric.writeRequests.getCount());
        assertEquals(0, cfs.metric.readRequests.getCount());

        int numOperations = 5;

        // Execute INSERT operations
        for (int i = 0; i < numOperations; i++)
            session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (%d, '%s', '%s')",
                                          KEYSPACE, TABLE, i, "val" + i, "val" + i));

        // Verify writeRequests counter is incremented for inserts
        assertEquals(numOperations, cfs.metric.writeRequests.getCount());
        assertEquals(0, cfs.metric.readRequests.getCount());

        // Execute UPDATE operations
        for (int i = 0; i < numOperations; i++)
            session.execute(String.format("UPDATE %s.%s SET val2 = '%s' WHERE id = %d AND val1 = '%s'",
                                          KEYSPACE, TABLE, "updated" + i, i, "val" + i));

        // Verify counter increments for updates
        assertEquals(numOperations * 2, cfs.metric.writeRequests.getCount());

        // Execute DELETE operations
        for (int i = 0; i < numOperations; i++)
            session.execute(String.format("DELETE FROM %s.%s WHERE id = %d AND val1 = '%s'",
                                          KEYSPACE, TABLE, i, "val" + i));

        // Verify counter increments for deletes
        assertEquals(numOperations * 3, cfs.metric.writeRequests.getCount());

        // Execute a read to verify writeRequests doesn't increment on reads
        session.execute(String.format("SELECT * FROM %s.%s WHERE id = 0 AND val1 = 'val0'", KEYSPACE, TABLE));

        // writeRequests should remain the same, readRequests should increment
        assertEquals(numOperations * 3, cfs.metric.writeRequests.getCount());
        assertEquals(1, cfs.metric.readRequests.getCount());
    }

    @Test
    public void testDeleteRequestsMetric()
    {
        ColumnFamilyStore cfs = recreateTable();

        // Initially, deleteRequests should be 0
        assertEquals(0, cfs.metric.deleteRequests.getCount());

        // Insert some data first
        for (int i = 0; i < 10; i++)
            session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (%d, '%s', '%s')", KEYSPACE, TABLE, i, "val" + i, "val" + i));

        // Verify deleteRequests is still 0 after inserts
        assertEquals(0, cfs.metric.deleteRequests.getCount());

        // Execute DELETE statements
        session.execute(String.format("DELETE FROM %s.%s WHERE id = 0 AND val1 = 'val0'", KEYSPACE, TABLE));
        assertEquals(1, cfs.metric.deleteRequests.getCount());

        session.execute(String.format("DELETE FROM %s.%s WHERE id = 1 AND val1 = 'val1'", KEYSPACE, TABLE));
        assertEquals(2, cfs.metric.deleteRequests.getCount());

        // Execute a partition deletion
        session.execute(String.format("DELETE FROM %s.%s WHERE id = 2", KEYSPACE, TABLE));
        assertEquals(3, cfs.metric.deleteRequests.getCount());

        // Execute multiple deletes
        for (int i = 3; i < 7; i++)
            session.execute(String.format("DELETE FROM %s.%s WHERE id = %d AND val1 = 'val%d'", KEYSPACE, TABLE, i, i));

        assertEquals(7, cfs.metric.deleteRequests.getCount());

        // Verify that UPDATE statements don't increment deleteRequests
        session.execute(String.format("UPDATE %s.%s SET val2 = 'updated' WHERE id = 7 AND val1 = 'val7'", KEYSPACE, TABLE));
        assertEquals(7, cfs.metric.deleteRequests.getCount());

        // Verify that INSERT with NULL values don't increment deleteRequests
        session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (8, 'val8', null)", KEYSPACE, TABLE));
        assertEquals(7, cfs.metric.deleteRequests.getCount());

        // Test BATCH with multiple DELETE statements
        String batchQuery = String.format(
        "BEGIN BATCH " +
        "DELETE FROM %s.%s WHERE id = 8 AND val1 = 'val8'; " +
        "DELETE FROM %s.%s WHERE id = 9 AND val1 = 'val9'; " +
        "APPLY BATCH",
        KEYSPACE, TABLE, KEYSPACE, TABLE);

        session.execute(batchQuery);

        // Each DELETE in the batch should increment the counter
        assertEquals(9, cfs.metric.deleteRequests.getCount());

        // Test mixed BATCH with DELETE, UPDATE, and INSERT
        session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (10, 'val10', 'val10')", KEYSPACE, TABLE));
        session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (11, 'val11', 'val11')", KEYSPACE, TABLE));

        String mixedBatchQuery = String.format(
        "BEGIN BATCH " +
        "DELETE FROM %s.%s WHERE id = 10; " +
        "UPDATE %s.%s SET val2 = 'updated' WHERE id = 11 AND val1 = 'val11'; " +
        "INSERT INTO %s.%s (id, val1, val2) VALUES (12, 'val12', 'val12'); " +
        "APPLY BATCH",
        KEYSPACE, TABLE, KEYSPACE, TABLE, KEYSPACE, TABLE);

        session.execute(mixedBatchQuery);

        // Only the DELETE statement in the mixed batch should increment the counter
        assertEquals(10, cfs.metric.deleteRequests.getCount());

        // Test range deletion
        // Insert data with multiple clustering columns
        for (int i = 13; i < 20; i++)
            session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (13, 'val%d', 'data%d')", KEYSPACE, TABLE, i, i));

        // Execute a range deletion - deletes multiple rows with same partition key but different clustering keys
        session.execute(String.format("DELETE FROM %s.%s WHERE id = 13 AND val1 > 'val15' AND val1 < 'val19'", KEYSPACE, TABLE));

        // Range deletion should increment the counter once
        assertEquals(11, cfs.metric.deleteRequests.getCount());

        //Test delete of multiple partition keys
        for (int i = 20; i < 25; i++)
            session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (%d, 'val%d', 'data%d')", KEYSPACE, TABLE, i, i, i));

        // Execute multiple partition deletes
        session.execute(String.format("DELETE FROM %s.%s WHERE id in (20,21,22,24,25)", KEYSPACE, TABLE));

        assertEquals(12, cfs.metric.deleteRequests.getCount());

        //Test delete of multiple clustering keys
        for (int i = 25; i < 30; i++)
            session.execute(String.format("INSERT INTO %s.%s (id, val1, val2) VALUES (25, 'val%d', 'data%d')", KEYSPACE, TABLE, i, i));

        // Execute multiple clustering keys deletes
        session.execute(String.format("DELETE FROM %s.%s WHERE id = 25 and val1 in ('val25', 'val26', 'val27')", KEYSPACE, TABLE));

        assertEquals(13, cfs.metric.deleteRequests.getCount());

        // Test multiple slices scenario - create a table with composite clustering key
        String multiSliceTable = "multi_slice_test";
        session.execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, multiSliceTable));
        session.execute(String.format("CREATE TABLE %s.%s (id int, ck1 text, ck2 int, val text, PRIMARY KEY(id, ck1, ck2))", KEYSPACE, multiSliceTable));

        ColumnFamilyStore multiSliceCfs = ColumnFamilyStore.getIfExists(KEYSPACE, multiSliceTable);

        // Insert test data
        for (int i = 0; i < 5; i++)
        {
            for (int j = 0; j < 10; j++)
            {
                session.execute(String.format("INSERT INTO %s.%s (id, ck1, ck2, val) VALUES (100, 'ck%d', %d, 'data')", KEYSPACE, multiSliceTable, i, j));
            }
        }

        // Test 1: Execute a delete with IN on first clustering column and range on second clustering column
        // This creates multiple slices: one slice per value in the IN clause
        // DELETE WHERE id = 100 AND ck1 IN ('ck0', 'ck1', 'ck2') AND ck2 > 3 AND ck2 < 7
        session.execute(String.format("DELETE FROM %s.%s WHERE id = 100 AND ck1 IN ('ck0', 'ck1', 'ck2') AND ck2 > 3 AND ck2 < 7", KEYSPACE, multiSliceTable));

        // Should increment by 1
        assertEquals(1, multiSliceCfs.metric.deleteRequests.getCount());

        // Test 2: Execute a delete with IN on both clustering columns (specific clustering keys, not slices)
        // This creates multiple specific deletes: one per combination of clustering key values
        // DELETE WHERE id = 100 AND ck1 IN ('ck3', 'ck4') AND ck2 IN (5, 6, 7)
        session.execute(String.format("DELETE FROM %s.%s WHERE id = 100 AND ck1 IN ('ck3', 'ck4') AND ck2 IN (5, 6, 7)", KEYSPACE, multiSliceTable));

        // Should increment by 1 (just once for the DELETE statement regardless of the number of rows that get deleted)
        assertEquals(2, multiSliceCfs.metric.deleteRequests.getCount());

        // Clean up
        session.execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, multiSliceTable));
    }

    @AfterClass
    public static void tearDown()
    {
        if (cluster != null)
            cluster.close();
        if (cassandra != null)
            cassandra.stop();
    }
}
