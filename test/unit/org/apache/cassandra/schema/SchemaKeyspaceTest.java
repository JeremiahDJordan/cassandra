/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.cassandra.schema;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Consumer;

import com.google.common.collect.ImmutableMap;

import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.functions.FunctionName;
import org.apache.cassandra.cql3.functions.UDAggregate;
import org.apache.cassandra.cql3.functions.UDFunction;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.reads.repair.ReadRepairStrategy;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.cql3.QueryProcessor.executeOnceInternal;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
public class SchemaKeyspaceTest
{
    private static final String KEYSPACE1 = "CFMetaDataTest1";
    private static final String CF_STANDARD1 = "Standard1";

    @BeforeClass
    public static void defineSchema() throws ConfigurationException
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE1,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE1, CF_STANDARD1));

        MessagingService.instance().listen();
    }

    /**
     * Helper method to run a test with different storage compatibility modes.
     * This ensures schema mutations work correctly in both CC5 and CC4 modes.
     *
     * @param test The test logic to run for each mode
     * @param validateMetadata If true, validates that schema table metadata matches the expected format for each mode
     */
    private void runWithAllCompatibilityModes(TestWithMode test, boolean validateMetadata) throws Exception
    {
        StorageCompatibilityMode[] modes = {
            StorageCompatibilityMode.NONE,      // CC5 mode
            StorageCompatibilityMode.HCD_1,      // CC4 compatibility mode
            StorageCompatibilityMode.CASSANDRA_4, // Cassandra 4 compatibility mode
            StorageCompatibilityMode.UPGRADING,
            StorageCompatibilityMode.CASSANDRA_5, // Cassandra 5 compatibility mode
            StorageCompatibilityMode.HCD_2       // CC5 compatibility mode
        };

        for (StorageCompatibilityMode mode : modes)
        {
            StorageCompatibilityMode original = DatabaseDescriptor.getStorageCompatibilityMode();
            try
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);

                if (validateMetadata)
                {
                    validateSchemaTableMetadata(mode);
                }

                test.run(mode);
            }
            finally
            {
                DatabaseDescriptor.setStorageCompatibilityMode(original);
            }
        }
    }

    /**
     * Validates that the schema table metadata (Tables and Views) matches the expected format
     * for the given storage compatibility mode.
     */
    private void validateSchemaTableMetadata(StorageCompatibilityMode mode)
    {
        KeyspaceMetadata ksm = SchemaKeyspace.metadata();

        // Validate Tables table
        TableMetadata tablesTable = ksm.tables.getNullable(SchemaKeyspaceTables.TABLES);
        assertNotNull("Tables table should exist in mode " + mode, tablesTable);

        ColumnMetadata memtableColumn = tablesTable.getColumn(new ColumnIdentifier("memtable", true));
        assertNotNull("Memtable column should exist in mode " + mode, memtableColumn);

        String expectedType = mode == StorageCompatibilityMode.HCD_1 ? "frozen<map<text, text>>" : "text";
        assertEquals("Memtable column type should match mode " + mode,
                    expectedType,
                    memtableColumn.type.asCQL3Type().toString());

        // Validate Views table
        TableMetadata viewsTable = ksm.tables.getNullable(SchemaKeyspaceTables.VIEWS);
        assertNotNull("Views table should exist in mode " + mode, viewsTable);

        ColumnMetadata viewMemtableColumn = viewsTable.getColumn(new ColumnIdentifier("memtable", true));
        assertNotNull("View memtable column should exist in mode " + mode, viewMemtableColumn);

        assertEquals("View memtable column type should match mode " + mode,
                    expectedType,
                    viewMemtableColumn.type.asCQL3Type().toString());

        // Cassandra 4.1 and 5.0 have no deterministic and monotonic columns
        boolean hasDeterminismColumns = mode != StorageCompatibilityMode.CASSANDRA_4;
        TableMetadata functionsTable = ksm.tables.getNullable(SchemaKeyspaceTables.FUNCTIONS);
        TableMetadata aggregatesTable = ksm.tables.getNullable(SchemaKeyspaceTables.AGGREGATES);
        for (String column : new String[]{ "deterministic", "monotonic", "monotonic_on" })
            assertEquals("Functions " + column + " column in mode " + mode, hasDeterminismColumns, functionsTable.getColumn(new ColumnIdentifier(column, true)) != null);
        assertEquals("Aggregates deterministic column in mode " + mode, hasDeterminismColumns, aggregatesTable.getColumn(new ColumnIdentifier("deterministic", true)) != null);

        // fast_path and auto_repair are 6.0 columns, absent from the CC4 and CC5 layouts
        boolean has60Columns = !mode.isBefore(6);
        TableMetadata keyspacesTable = ksm.tables.getNullable(SchemaKeyspaceTables.KEYSPACES);
        assertEquals("Keyspaces fast_path column in mode " + mode, has60Columns, hasColumn(keyspacesTable, "fast_path"));
        assertEquals("Tables fast_path column in mode " + mode, has60Columns, hasColumn(tablesTable, "fast_path"));
        assertEquals("Tables auto_repair column in mode " + mode, has60Columns, hasColumn(tablesTable, "auto_repair"));
        assertEquals("Views auto_repair column in mode " + mode, has60Columns, hasColumn(viewsTable, "auto_repair"));
    }

    private static boolean hasColumn(TableMetadata table, String name)
    {
        return table.getColumn(new ColumnIdentifier(name, true)) != null;
    }

    @FunctionalInterface
    private interface TestWithMode
    {
        void run(StorageCompatibilityMode mode) throws Exception;
    }

    @Test
    public void testConversionsInverses() throws Exception
    {
        runWithAllCompatibilityModes(mode -> {
            for (String keyspaceName : Schema.instance.distributedKeyspaces().names())
            {
                for (ColumnFamilyStore cfs : Keyspace.open(keyspaceName).getColumnFamilyStores())
                {
                    checkInverses(cfs.metadata());

                    // Testing with compression to catch #3558
                    TableMetadata withCompression = cfs.metadata().unbuild().compression(CompressionParams.snappy(32768)).build();
                    checkInverses(withCompression);
                }
            }
        }, true); // Validate metadata for each mode
    }

    @Test
    public void testFunctionMutation() throws Exception
    {
        FunctionName stateFunction = new FunctionName(KEYSPACE1, "state");
        UDFunction function = UDFunction.createBrokenFunction(stateFunction,
                                                              Arrays.asList(ColumnIdentifier.getInterned("s", false), ColumnIdentifier.getInterned("v", false)),
                                                              Arrays.asList(Int32Type.instance, Int32Type.instance),
                                                              Int32Type.instance,
                                                              true,
                                                              "java",
                                                              "return s;",
                                                              true,
                                                              true,
                                                              Collections.emptyList(),
                                                              new InvalidRequestException("not compiled"));
        UDAggregate aggregate = UDAggregate.create(Collections.singleton(function),
                                                   new FunctionName(KEYSPACE1, "aggregate"),
                                                   Collections.singletonList(Int32Type.instance),
                                                   Int32Type.instance,
                                                   stateFunction,
                                                   null,
                                                   Int32Type.instance,
                                                   null,
                                                   true);
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(KEYSPACE1)
                                                   .withSwapped(UserFunctions.builder().add(function, aggregate).build());
        runWithAllCompatibilityModes(mode -> {
            Mutation mutation = SchemaKeyspace.makeCreateKeyspaceMutation(keyspace, FBUtilities.timestampMicros()).build();
            boolean hasDeterminism = mode != StorageCompatibilityMode.CASSANDRA_4;
            for (String column : new String[]{ "deterministic", "monotonic", "monotonic_on" })
                assertEquals("functions " + column + " in mode " + mode, hasDeterminism, writesColumn(mutation, SchemaKeyspaceTables.FUNCTIONS, column));
            assertEquals("aggregates in mode " + mode, hasDeterminism, writesColumn(mutation, SchemaKeyspaceTables.AGGREGATES, "deterministic"));
        }, true);
    }

    @Test
    public void testMemtableMutation() throws Exception
    {
        TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE1, CF_STANDARD1).unbuild()
                                             .memtable(MemtableParams.get("skiplist"))
                                             .build();
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(KEYSPACE1).withSwapped(Tables.of(table));
        runWithAllCompatibilityModes(mode -> {
            Mutation mutation = SchemaKeyspace.makeCreateKeyspaceMutation(keyspace, FBUtilities.timestampMicros()).build();
            PartitionUpdate update = mutation.getPartitionUpdate(SchemaKeyspace.metadata().tables.getNullable(SchemaKeyspaceTables.TABLES));
            Cell<?> cell = update.getRow(Clustering.make(UTF8Type.instance.decompose(CF_STANDARD1)))
                                 .getCell(update.metadata().getColumn(new ColumnIdentifier("memtable", true)));
            Object expected = mode == StorageCompatibilityMode.HCD_1 ? ImmutableMap.of("class", "SkipListMemtable") : "skiplist";
            assertEquals("memtable in mode " + mode, expected, cell.column().type.compose(cell.buffer()));
        }, true);
    }

    private static boolean writesColumn(Mutation mutation, String schemaTable, String column)
    {
        PartitionUpdate update = mutation.getPartitionUpdate(SchemaKeyspace.metadata().tables.getNullable(schemaTable));
        for (ColumnMetadata written : update.columns().regulars)
        {
            if (written.name.toString().equals(column))
                return true;
        }
        return false;
    }

    @Test
    public void testKeyspaceMutation() throws Exception
    {
        runWithAllCompatibilityModes(mode -> {
            KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(KEYSPACE1);
            Mutation mutation = SchemaKeyspace.makeCreateKeyspaceMutation(keyspace, FBUtilities.timestampMicros()).build();
            PartitionUpdate update = mutation.getPartitionUpdate(SchemaKeyspace.metadata().tables.getNullable(SchemaKeyspaceTables.KEYSPACES));
            boolean hasFastPath = false;
            for (ColumnMetadata column : update.columns().regulars)
                hasFastPath |= column.name.toString().equals("fast_path");
            // the live table keeps the layout of the mode the node started in
            boolean liveHasFastPath = hasColumn(Schema.instance.getTableMetadata(SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.KEYSPACES), "fast_path");
            assertEquals("fast_path written in mode " + mode,
                         liveHasFastPath && !mode.isBefore(6),
                         hasFastPath);
        }, true);
    }

    @Test
    public void testExtensions() throws Exception
    {
        runWithAllCompatibilityModes(mode -> {
            String keyspace = "SandBox";

            createTable(keyspace, "CREATE TABLE test (a text primary key, b int, c int)");

            TableMetadata metadata = Schema.instance.getTableMetadata(keyspace, "test");
            assertTrue("extensions should be empty", metadata.params.extensions.isEmpty());

            ImmutableMap<String, ByteBuffer> extensions = ImmutableMap.of("From ... with Love",
                                                                          ByteBuffer.wrap(new byte[]{0, 0, 7}));

            TableMetadata copy = metadata.unbuild().extensions(extensions).build();

            updateTable(keyspace, metadata, copy);

            metadata = Schema.instance.getTableMetadata(keyspace, "test");
            assertEquals(extensions, metadata.params.extensions);
        }, true); // Validate metadata for each mode
    }

    @Test
    public void testMetricsExtensions()
    {
        createTable("SandBoxMetrics", String.format("CREATE TABLE %s (a text primary key, b int, c int) WITH extensions = {'%s': '%s'}",
                                                          "test",
                                                          TableMetrics.TABLE_EXTENSIONS_HISTOGRAMS_METRICS_KEY,
                                                          TableMetrics.MetricsAggregation.AGGREGATED.asCQLString()));

        TableMetadata metadata = Schema.instance.getTableMetadata("SandBoxMetrics", "test");
        assertNotNull(metadata);

        ImmutableMap<String, ByteBuffer> extensions = metadata.params.extensions;
        assertNotNull(extensions);
        assertFalse("extensions should not be empty", extensions.isEmpty());

        assertEquals(TableMetrics.MetricsAggregation.AGGREGATED, TableMetrics.MetricsAggregation.fromMetadata(metadata));

        Consumer<TableMetrics.MetricsAggregation> changeMetricAggregation = aggregation -> {
            TableMetadata meta = Schema.instance.getTableMetadata("SandBoxMetrics", "test");

            ImmutableMap<String, ByteBuffer> extensionsMap = ImmutableMap.of(TableMetrics.TABLE_EXTENSIONS_HISTOGRAMS_METRICS_KEY,
                                                                             ByteBuffer.wrap(new byte[]{aggregation.val}));

            TableMetadata alteredMetadata = meta.unbuild().extensions(extensionsMap).build();

            updateTable("SandBoxMetrics", meta, alteredMetadata);
        };

        changeMetricAggregation.accept(TableMetrics.MetricsAggregation.INDIVIDUAL);
        metadata = Schema.instance.getTableMetadata("SandBoxMetrics", "test");
        assertEquals(TableMetrics.MetricsAggregation.INDIVIDUAL, TableMetrics.MetricsAggregation.fromMetadata(metadata));

        changeMetricAggregation.accept(TableMetrics.MetricsAggregation.AGGREGATED);
        metadata = Schema.instance.getTableMetadata("SandBoxMetrics", "test");
        assertEquals(TableMetrics.MetricsAggregation.AGGREGATED, TableMetrics.MetricsAggregation.fromMetadata(metadata));
    }

    @Test
    public void testReadRepair() throws Exception
    {
        runWithAllCompatibilityModes(mode -> {
            createTable("ks", "CREATE TABLE tbl (a text primary key, b int, c int) WITH read_repair='none'");
            TableMetadata metadata = Schema.instance.getTableMetadata("ks", "tbl");
            Assert.assertEquals(ReadRepairStrategy.NONE, metadata.params.readRepair);
        }, true); // Validate metadata for each mode
    }

    @Test
    public void testAutoSnapshotEnabledOnTable()
    {
        Assume.assumeTrue(DatabaseDescriptor.isAutoSnapshot());
        String keyspaceName = "AutoSnapshot";
        String tableName = "table1";

        createTable(keyspaceName, "CREATE TABLE " + tableName + " (a text primary key, b int) WITH allow_auto_snapshot = true");

        ColumnFamilyStore cfs = Keyspace.open(keyspaceName).getColumnFamilyStore(tableName);

        assertTrue(cfs.isAutoSnapshotEnabled());

        SchemaTestUtil.announceTableDrop(keyspaceName, tableName);

        assertFalse(Util.listSnapshots(cfs).isEmpty());
    }

    @Test
    public void testAutoSnapshotDisabledOnTable()
    {
        Assume.assumeTrue(DatabaseDescriptor.isAutoSnapshot());
        String keyspaceName = "AutoSnapshot";
        String tableName = "table2";

        createTable(keyspaceName, "CREATE TABLE " + tableName + " (a text primary key, b int) WITH allow_auto_snapshot = false");

        ColumnFamilyStore cfs = Keyspace.open(keyspaceName).getColumnFamilyStore(tableName);

        assertFalse(cfs.isAutoSnapshotEnabled());

        SchemaTestUtil.announceTableDrop(keyspaceName, tableName);

        assertTrue(Util.listSnapshots(cfs).isEmpty());
    }

    private static void updateTable(String keyspace, TableMetadata oldTable, TableMetadata newTable)
    {
        KeyspaceMetadata ksm = Schema.instance.getKeyspaceInstance(keyspace).getMetadata();
        ksm = ksm.withSwapped(ksm.tables.without(oldTable).with(newTable));
        SchemaTestUtil.addOrUpdateKeyspace(ksm);
    }

    private static void createTable(String keyspace, String cql)
    {
        TableMetadata table = CreateTableStatement.parse(cql, keyspace).build();
        KeyspaceMetadata ksm = KeyspaceMetadata.create(keyspace, KeyspaceParams.simple(1), Tables.of(table));
        SchemaTestUtil.addOrUpdateKeyspace(ksm);
    }

    private static void checkInverses(TableMetadata metadata) throws Exception
    {
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(metadata.keyspace);

        // Test schema conversion
        Mutation rm = SchemaKeyspace.makeCreateTableMutation(keyspace, metadata, FBUtilities.timestampMicros()).build();
        PartitionUpdate serializedCf = rm.getPartitionUpdate(Schema.instance.getTableMetadata(SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.TABLES));
        PartitionUpdate serializedCD = rm.getPartitionUpdate(Schema.instance.getTableMetadata(SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.COLUMNS));

        UntypedResultSet.Row tableRow = QueryProcessor.resultify(String.format("SELECT * FROM %s.%s", SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.TABLES),
                                                                 UnfilteredRowIterators.filter(serializedCf.unfilteredIterator(), FBUtilities.nowInSeconds()))
                                                      .one();
        TableParams params = SchemaKeyspace.createTableParamsFromRow(tableRow, metadata.keyspace, metadata.name);

        UntypedResultSet columnsRows = QueryProcessor.resultify(String.format("SELECT * FROM %s.%s", SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.COLUMNS),
                                                                UnfilteredRowIterators.filter(serializedCD.unfilteredIterator(), FBUtilities.nowInSeconds()));
        Set<ColumnMetadata> columns = new HashSet<>();
        for (UntypedResultSet.Row row : columnsRows)
            columns.add(SchemaKeyspace.createColumnFromRow(row, Types.none(), UserFunctions.none(), false));

        assertEquals(metadata.params, params);
        assertEquals(new HashSet<>(metadata.columns()), columns);
    }

    @Test(expected = SchemaKeyspace.MissingColumns.class)
    public void testSchemaNoPartition()
    {
        String testKS = "test_schema_no_partition";
        String testTable = "invalid_table";
        SchemaLoader.createKeyspace(testKS,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(testKS, testTable));
        // Delete partition column in the schema
        String query = String.format("DELETE FROM %s.%s WHERE keyspace_name=? and table_name=? and column_name=?", SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.COLUMNS);
        executeOnceInternal(query, testKS, testTable, "key");
        SchemaKeyspace.fetchNonSystemKeyspaces();
    }

    @Test(expected = SchemaKeyspace.MissingColumns.class)
    public void testSchemaNoColumn()
    {
        String testKS = "test_schema_no_Column";
        String testTable = "invalid_table";
        SchemaLoader.createKeyspace(testKS,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(testKS, testTable));
        // Delete all colmns in the schema
        String query = String.format("DELETE FROM %s.%s WHERE keyspace_name=? and table_name=?", SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.COLUMNS);
        executeOnceInternal(query, testKS, testTable);
        SchemaKeyspace.fetchNonSystemKeyspaces();
    }

    @Test
    public void testIsKeyspaceWithLocalStrategy()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.TEST_ALLOW_LOCAL_STRATEGY, true))
        {
            assertTrue(Schema.isKeyspaceWithLocalStrategy("system"));
            assertTrue(Schema.isKeyspaceWithLocalStrategy(Schema.instance.getKeyspaceMetadata("system")));
            assertFalse(Schema.isKeyspaceWithLocalStrategy("non_existing"));

            SchemaLoader.createKeyspace("local_ks", KeyspaceParams.local());
            SchemaLoader.createKeyspace("simple_ks", KeyspaceParams.simple(3));

            assertTrue(Schema.isKeyspaceWithLocalStrategy("local_ks"));
            assertTrue(Schema.isKeyspaceWithLocalStrategy(Schema.instance.getKeyspaceMetadata("local_ks")));
            assertFalse(Schema.isKeyspaceWithLocalStrategy("simple_ks"));
        }
        finally
        {
            String query = String.format("DROP KEYSPACE %s", "local_ks");
            executeOnceInternal(query);
            query = String.format("DROP KEYSPACE %s", "simple_ks");
            executeOnceInternal(query);
        }
    }

    @Test
    public void testEverywhere()
    {
        SchemaLoader.createKeyspace("everywhereKeyspace", KeyspaceParams.everywhere());
        assertFalse(Schema.isKeyspaceWithLocalStrategy("everywhereKeyspace"));
    }
}
