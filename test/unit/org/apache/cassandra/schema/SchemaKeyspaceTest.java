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
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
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
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.cql3.functions.FunctionName;
import org.apache.cassandra.cql3.functions.UDAggregate;
import org.apache.cassandra.cql3.functions.UDFunction;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.reads.repair.ReadRepairStrategy;
import org.apache.cassandra.tcm.migration.UpgradeSourceRecord;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.cql3.QueryProcessor.executeOnceInternal;
import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
public class SchemaKeyspaceTest
{
    private static final String KEYSPACE1 = "CFMetaDataTest1";
    private static final String CF_STANDARD1 = "Standard1";

    // The system_schema layouts of the versions the compatibility modes upgrade from, from their sources: Cassandra
    // 4.1.12, Cassandra 5.0.9, DataStax 5.0 in HCD_1 (CC4's, with allow_auto_snapshot and incremental_backups) and in
    // HCD_2, the 5.0 ones without auto_repair, which they have only with AUTOREPAIR_ENABLE. Cassandra 4.1 has no
    // column_masks table.
    private static final Map<String, String> APACHE_4_1 = ImmutableMap.<String, String>builder()
        .put(SchemaKeyspaceTables.KEYSPACES, "keyspace_name text,durable_writes boolean,replication frozen<map<text, text>>,PRIMARY KEY ((keyspace_name)))")
        .put(SchemaKeyspaceTables.TABLES, "keyspace_name text,table_name text,bloom_filter_fp_chance double,caching frozen<map<text, text>>,comment text,compaction frozen<map<text, text>>,compression frozen<map<text, text>>,memtable text,crc_check_chance double,dclocal_read_repair_chance double,default_time_to_live int,extensions frozen<map<text, blob>>,flags frozen<set<text>>,gc_grace_seconds int,id uuid,max_index_interval int,memtable_flush_period_in_ms int,min_index_interval int,read_repair_chance double,speculative_retry text,additional_write_policy text,cdc boolean,read_repair text,PRIMARY KEY ((keyspace_name), table_name))")
        .put(SchemaKeyspaceTables.COLUMNS, "keyspace_name text,table_name text,column_name text,clustering_order text,column_name_bytes blob,kind text,position int,type text,PRIMARY KEY ((keyspace_name), table_name, column_name))")
        .put(SchemaKeyspaceTables.DROPPED_COLUMNS, "keyspace_name text,table_name text,column_name text,dropped_time timestamp,kind text,type text,PRIMARY KEY ((keyspace_name), table_name, column_name))")
        .put(SchemaKeyspaceTables.TRIGGERS, "keyspace_name text,table_name text,trigger_name text,options frozen<map<text, text>>,PRIMARY KEY ((keyspace_name), table_name, trigger_name))")
        .put(SchemaKeyspaceTables.VIEWS, "keyspace_name text,view_name text,base_table_id uuid,base_table_name text,where_clause text,bloom_filter_fp_chance double,caching frozen<map<text, text>>,comment text,compaction frozen<map<text, text>>,compression frozen<map<text, text>>,memtable text,crc_check_chance double,dclocal_read_repair_chance double,default_time_to_live int,extensions frozen<map<text, blob>>,gc_grace_seconds int,id uuid,include_all_columns boolean,max_index_interval int,memtable_flush_period_in_ms int,min_index_interval int,read_repair_chance double,speculative_retry text,additional_write_policy text,cdc boolean,read_repair text,PRIMARY KEY ((keyspace_name), view_name))")
        .put(SchemaKeyspaceTables.TYPES, "keyspace_name text,type_name text,field_names frozen<list<text>>,field_types frozen<list<text>>,PRIMARY KEY ((keyspace_name), type_name))")
        .put(SchemaKeyspaceTables.FUNCTIONS, "keyspace_name text,function_name text,argument_types frozen<list<text>>,argument_names frozen<list<text>>,body text,language text,return_type text,called_on_null_input boolean,PRIMARY KEY ((keyspace_name), function_name, argument_types))")
        .put(SchemaKeyspaceTables.AGGREGATES, "keyspace_name text,aggregate_name text,argument_types frozen<list<text>>,final_func text,initcond text,return_type text,state_func text,state_type text,PRIMARY KEY ((keyspace_name), aggregate_name, argument_types))")
        .put(SchemaKeyspaceTables.INDEXES, "keyspace_name text,table_name text,index_name text,kind text,options frozen<map<text, text>>,PRIMARY KEY ((keyspace_name), table_name, index_name))")
        .build();
    private static final Map<String, String> APACHE_5_0 = ImmutableMap.<String, String>builder()
        .put(SchemaKeyspaceTables.KEYSPACES, "keyspace_name text,durable_writes boolean,replication frozen<map<text, text>>,PRIMARY KEY ((keyspace_name)))")
        .put(SchemaKeyspaceTables.TABLES, "keyspace_name text,table_name text,allow_auto_snapshot boolean,bloom_filter_fp_chance double,caching frozen<map<text, text>>,comment text,compaction frozen<map<text, text>>,compression frozen<map<text, text>>,memtable text,crc_check_chance double,dclocal_read_repair_chance double,default_time_to_live int,extensions frozen<map<text, blob>>,flags frozen<set<text>>,gc_grace_seconds int,incremental_backups boolean,id uuid,max_index_interval int,memtable_flush_period_in_ms int,min_index_interval int,read_repair_chance double,speculative_retry text,additional_write_policy text,cdc boolean,read_repair text,PRIMARY KEY ((keyspace_name), table_name))")
        .put(SchemaKeyspaceTables.COLUMNS, "keyspace_name text,table_name text,column_name text,clustering_order text,column_name_bytes blob,kind text,position int,type text,PRIMARY KEY ((keyspace_name), table_name, column_name))")
        .put(SchemaKeyspaceTables.COLUMN_MASKS, "keyspace_name text,table_name text,column_name text,function_keyspace text,function_name text,function_argument_types frozen<list<text>>,function_argument_values frozen<list<text>>,function_argument_nulls frozen<list<boolean>>,PRIMARY KEY ((keyspace_name), table_name, column_name))")
        .put(SchemaKeyspaceTables.DROPPED_COLUMNS, "keyspace_name text,table_name text,column_name text,dropped_time timestamp,kind text,type text,PRIMARY KEY ((keyspace_name), table_name, column_name))")
        .put(SchemaKeyspaceTables.TRIGGERS, "keyspace_name text,table_name text,trigger_name text,options frozen<map<text, text>>,PRIMARY KEY ((keyspace_name), table_name, trigger_name))")
        .put(SchemaKeyspaceTables.VIEWS, "keyspace_name text,view_name text,base_table_id uuid,base_table_name text,where_clause text,allow_auto_snapshot boolean,bloom_filter_fp_chance double,caching frozen<map<text, text>>,comment text,compaction frozen<map<text, text>>,compression frozen<map<text, text>>,memtable text,crc_check_chance double,dclocal_read_repair_chance double,default_time_to_live int,extensions frozen<map<text, blob>>,gc_grace_seconds int,incremental_backups boolean,id uuid,include_all_columns boolean,max_index_interval int,memtable_flush_period_in_ms int,min_index_interval int,read_repair_chance double,speculative_retry text,additional_write_policy text,cdc boolean,read_repair text,PRIMARY KEY ((keyspace_name), view_name))")
        .put(SchemaKeyspaceTables.TYPES, "keyspace_name text,type_name text,field_names frozen<list<text>>,field_types frozen<list<text>>,PRIMARY KEY ((keyspace_name), type_name))")
        .put(SchemaKeyspaceTables.FUNCTIONS, "keyspace_name text,function_name text,argument_types frozen<list<text>>,argument_names frozen<list<text>>,body text,language text,return_type text,called_on_null_input boolean,PRIMARY KEY ((keyspace_name), function_name, argument_types))")
        .put(SchemaKeyspaceTables.AGGREGATES, "keyspace_name text,aggregate_name text,argument_types frozen<list<text>>,final_func text,initcond text,return_type text,state_func text,state_type text,PRIMARY KEY ((keyspace_name), aggregate_name, argument_types))")
        .put(SchemaKeyspaceTables.INDEXES, "keyspace_name text,table_name text,index_name text,kind text,options frozen<map<text, text>>,PRIMARY KEY ((keyspace_name), table_name, index_name))")
        .build();

    private static final Map<String, String> CC5_IN_HCD_1 = ImmutableMap.<String, String>builder()
        .put(SchemaKeyspaceTables.KEYSPACES, "keyspace_name text,durable_writes boolean,replication frozen<map<text, text>>,graph_engine text,PRIMARY KEY ((keyspace_name)))")
        .put(SchemaKeyspaceTables.TABLES, "keyspace_name text,table_name text,allow_auto_snapshot boolean,bloom_filter_fp_chance double,caching frozen<map<text, text>>,comment text,compaction frozen<map<text, text>>,compression frozen<map<text, text>>,memtable frozen<map<text, text>>,crc_check_chance double,dclocal_read_repair_chance double,default_time_to_live int,extensions frozen<map<text, blob>>,flags frozen<set<text>>,gc_grace_seconds int,incremental_backups boolean,id uuid,max_index_interval int,memtable_flush_period_in_ms int,min_index_interval int,nodesync frozen<map<text, text>>,read_repair_chance double,speculative_retry text,additional_write_policy text,cdc boolean,read_repair text,PRIMARY KEY ((keyspace_name), table_name))")
        .put(SchemaKeyspaceTables.COLUMNS, "keyspace_name text,table_name text,column_name text,clustering_order text,column_name_bytes blob,kind text,position int,type text,required_for_liveness boolean,PRIMARY KEY ((keyspace_name), table_name, column_name))")
        .put(SchemaKeyspaceTables.DROPPED_COLUMNS, "keyspace_name text,table_name text,column_name text,dropped_time timestamp,kind text,type text,PRIMARY KEY ((keyspace_name), table_name, column_name))")
        .put(SchemaKeyspaceTables.TRIGGERS, "keyspace_name text,table_name text,trigger_name text,options frozen<map<text, text>>,PRIMARY KEY ((keyspace_name), table_name, trigger_name))")
        .put(SchemaKeyspaceTables.VIEWS, "keyspace_name text,view_name text,base_table_id uuid,base_table_name text,where_clause text,allow_auto_snapshot boolean,bloom_filter_fp_chance double,caching frozen<map<text, text>>,comment text,compaction frozen<map<text, text>>,compression frozen<map<text, text>>,memtable frozen<map<text, text>>,crc_check_chance double,dclocal_read_repair_chance double,default_time_to_live int,extensions frozen<map<text, blob>>,gc_grace_seconds int,incremental_backups boolean,id uuid,include_all_columns boolean,max_index_interval int,memtable_flush_period_in_ms int,min_index_interval int,nodesync frozen<map<text, text>>,read_repair_chance double,speculative_retry text,additional_write_policy text,cdc boolean,version int,read_repair text,PRIMARY KEY ((keyspace_name), view_name))")
        .put(SchemaKeyspaceTables.TYPES, "keyspace_name text,type_name text,field_names frozen<list<text>>,field_types frozen<list<text>>,PRIMARY KEY ((keyspace_name), type_name))")
        .put(SchemaKeyspaceTables.FUNCTIONS, "keyspace_name text,function_name text,argument_types frozen<list<text>>,argument_names frozen<list<text>>,body text,language text,return_type text,called_on_null_input boolean,deterministic boolean,monotonic boolean,monotonic_on frozen<list<text>>,PRIMARY KEY ((keyspace_name), function_name, argument_types))")
        .put(SchemaKeyspaceTables.AGGREGATES, "keyspace_name text,aggregate_name text,argument_types frozen<list<text>>,final_func text,initcond text,return_type text,state_func text,state_type text,deterministic boolean,PRIMARY KEY ((keyspace_name), aggregate_name, argument_types))")
        .put(SchemaKeyspaceTables.INDEXES, "keyspace_name text,table_name text,index_name text,kind text,options frozen<map<text, text>>,PRIMARY KEY ((keyspace_name), table_name, index_name))")
        .build();

    private static final Map<String, String> CC5 = ImmutableMap.<String, String>builder()
        .put(SchemaKeyspaceTables.KEYSPACES, "keyspace_name text,durable_writes boolean,replication frozen<map<text, text>>,graph_engine text,PRIMARY KEY ((keyspace_name)))")
        .put(SchemaKeyspaceTables.TABLES, "keyspace_name text,table_name text,allow_auto_snapshot boolean,bloom_filter_fp_chance double,caching frozen<map<text, text>>,comment text,compaction frozen<map<text, text>>,compression frozen<map<text, text>>,memtable text,crc_check_chance double,dclocal_read_repair_chance double,default_time_to_live int,extensions frozen<map<text, blob>>,flags frozen<set<text>>,gc_grace_seconds int,incremental_backups boolean,id uuid,max_index_interval int,memtable_flush_period_in_ms int,min_index_interval int,nodesync frozen<map<text, text>>,read_repair_chance double,speculative_retry text,additional_write_policy text,cdc boolean,read_repair text,PRIMARY KEY ((keyspace_name), table_name))")
        .put(SchemaKeyspaceTables.COLUMNS, "keyspace_name text,table_name text,column_name text,clustering_order text,column_name_bytes blob,kind text,position int,type text,required_for_liveness boolean,PRIMARY KEY ((keyspace_name), table_name, column_name))")
        .put(SchemaKeyspaceTables.COLUMN_MASKS, "keyspace_name text,table_name text,column_name text,function_keyspace text,function_name text,function_argument_types frozen<list<text>>,function_argument_values frozen<list<text>>,function_argument_nulls frozen<list<boolean>>,PRIMARY KEY ((keyspace_name), table_name, column_name))")
        .put(SchemaKeyspaceTables.DROPPED_COLUMNS, "keyspace_name text,table_name text,column_name text,dropped_time timestamp,kind text,type text,PRIMARY KEY ((keyspace_name), table_name, column_name))")
        .put(SchemaKeyspaceTables.TRIGGERS, "keyspace_name text,table_name text,trigger_name text,options frozen<map<text, text>>,PRIMARY KEY ((keyspace_name), table_name, trigger_name))")
        .put(SchemaKeyspaceTables.VIEWS, "keyspace_name text,view_name text,base_table_id uuid,base_table_name text,where_clause text,allow_auto_snapshot boolean,bloom_filter_fp_chance double,caching frozen<map<text, text>>,comment text,compaction frozen<map<text, text>>,compression frozen<map<text, text>>,memtable text,crc_check_chance double,dclocal_read_repair_chance double,default_time_to_live int,extensions frozen<map<text, blob>>,gc_grace_seconds int,incremental_backups boolean,id uuid,include_all_columns boolean,max_index_interval int,memtable_flush_period_in_ms int,min_index_interval int,nodesync frozen<map<text, text>>,read_repair_chance double,speculative_retry text,additional_write_policy text,cdc boolean,version int,read_repair text,PRIMARY KEY ((keyspace_name), view_name))")
        .put(SchemaKeyspaceTables.TYPES, "keyspace_name text,type_name text,field_names frozen<list<text>>,field_types frozen<list<text>>,PRIMARY KEY ((keyspace_name), type_name))")
        .put(SchemaKeyspaceTables.FUNCTIONS, "keyspace_name text,function_name text,argument_types frozen<list<text>>,argument_names frozen<list<text>>,body text,language text,return_type text,called_on_null_input boolean,deterministic boolean,monotonic boolean,monotonic_on frozen<list<text>>,PRIMARY KEY ((keyspace_name), function_name, argument_types))")
        .put(SchemaKeyspaceTables.AGGREGATES, "keyspace_name text,aggregate_name text,argument_types frozen<list<text>>,final_func text,initcond text,return_type text,state_func text,state_type text,deterministic boolean,PRIMARY KEY ((keyspace_name), aggregate_name, argument_types))")
        .put(SchemaKeyspaceTables.INDEXES, "keyspace_name text,table_name text,index_name text,kind text,options frozen<map<text, text>>,PRIMARY KEY ((keyspace_name), table_name, index_name))")
        .build();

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
     * A mode a node upgrades from is also run in UPGRADING and NONE with an upgrade source record of it, whose layouts
     * the schema tables keep.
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
            StorageCompatibilityMode.CASSANDRA_5, // Cassandra 5 compatibility mode
            StorageCompatibilityMode.HCD_2       // CC5 compatibility mode
        };

        for (StorageCompatibilityMode mode : modes)
        {
            runInLayoutsOf(mode, layoutMode -> {
                if (validateMetadata)
                {
                    validateSchemaTableMetadata(layoutMode);
                }

                test.run(layoutMode);
            });
        }
    }

    private static void runInLayoutsOf(StorageCompatibilityMode layoutMode, TestWithMode test) throws Exception
    {
        List<StorageCompatibilityMode> startModes = layoutMode.isBefore(6)
                                                    ? Arrays.asList(layoutMode, StorageCompatibilityMode.UPGRADING, StorageCompatibilityMode.NONE)
                                                    : Collections.singletonList(layoutMode);
        for (StorageCompatibilityMode startMode : startModes)
        {
            StorageCompatibilityMode original = DatabaseDescriptor.getStorageCompatibilityMode();
            try
            {
                DatabaseDescriptor.setStorageCompatibilityMode(startMode);
                if (startMode != layoutMode)
                    UpgradeSourceRecord.record(layoutMode);
                UpgradeSourceRecord.resetForTesting();

                test.run(layoutMode);
            }
            finally
            {
                DatabaseDescriptor.setStorageCompatibilityMode(original);
                new File(DatabaseDescriptor.getMetadataDirectory(), UpgradeSourceRecord.FILE).tryDelete();
                UpgradeSourceRecord.resetForTesting();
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

        // fast_path is a 6.0 column; auto_repair is one too, also in the Cassandra 5.0 and CC5 layouts with
        // AUTOREPAIR_ENABLE
        boolean has60Columns = !mode.isBefore(6);
        boolean hasAutoRepair = has60Columns || (!mode.isBefore(5) && CassandraRelevantProperties.AUTOREPAIR_ENABLE.getBoolean());
        TableMetadata keyspacesTable = ksm.tables.getNullable(SchemaKeyspaceTables.KEYSPACES);
        assertEquals("Keyspaces fast_path column in mode " + mode, has60Columns, hasColumn(keyspacesTable, "fast_path"));
        assertEquals("Tables fast_path column in mode " + mode, has60Columns, hasColumn(tablesTable, "fast_path"));
        assertEquals("Tables auto_repair column in mode " + mode, hasAutoRepair, hasColumn(tablesTable, "auto_repair"));
        assertEquals("Views auto_repair column in mode " + mode, hasAutoRepair, hasColumn(viewsTable, "auto_repair"));

        // the deterministic and monotonic columns are DataStax's, absent from the Cassandra layouts
        boolean hasDeterminismColumns = mode != StorageCompatibilityMode.CASSANDRA_4 && mode != StorageCompatibilityMode.CASSANDRA_5;
        assertEquals("Functions deterministic column in mode " + mode, hasDeterminismColumns, hasColumn(ksm.tables.getNullable(SchemaKeyspaceTables.FUNCTIONS), "deterministic"));
        assertEquals("Aggregates deterministic column in mode " + mode, hasDeterminismColumns, hasColumn(ksm.tables.getNullable(SchemaKeyspaceTables.AGGREGATES), "deterministic"));

        // a column other modes write is declared or recorded as dropped, so cells written in those modes are read
        assertDeclaredOrDropped(mode, keyspacesTable, "fast_path");
        assertDeclaredOrDropped(mode, tablesTable, "allow_auto_snapshot", "incremental_backups", "fast_path", "auto_repair");
        assertDeclaredOrDropped(mode, viewsTable, "allow_auto_snapshot", "incremental_backups", "auto_repair");
        assertDeclaredOrDropped(mode, ksm.tables.getNullable(SchemaKeyspaceTables.FUNCTIONS), "deterministic", "monotonic", "monotonic_on");
        assertDeclaredOrDropped(mode, ksm.tables.getNullable(SchemaKeyspaceTables.AGGREGATES), "deterministic");
    }

    private static void assertDeclaredOrDropped(StorageCompatibilityMode mode, TableMetadata table, String... columns)
    {
        for (String column : columns)
        {
            DroppedColumn dropped = table.droppedColumns.get(ByteBufferUtil.bytes(column));
            boolean deprecated = dropped != null && dropped.droppedTime == Long.MAX_VALUE;
            assertNotEquals(table.name + '.' + column + " declared or dropped in mode " + mode, hasColumn(table, column), deprecated);
        }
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
    public void testAutoRepairMutation() throws Exception
    {
        TableMetadata original = Schema.instance.getTableMetadata(KEYSPACE1, CF_STANDARD1);
        TableMetadata table = original.unbuild()
                                      .params(TableParams.builder(original.params)
                                                         .automatedRepair(AutoRepairParams.fromMap(ImmutableMap.of("full_enabled", "false")))
                                                         .build())
                                      .build();
        TableMetadata viewTable = TableMetadata.builder(KEYSPACE1, "auto_repair_view")
                                               .kind(TableMetadata.Kind.VIEW)
                                               .addPartitionKeyColumn("k", Int32Type.instance)
                                               .params(table.params)
                                               .build();
        ViewMetadata view = new ViewMetadata(original.id, original.name, true, WhereClause.empty(), viewTable);
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(KEYSPACE1);
        KeyspaceMetadata withView = keyspace.withSwapped(Views.of(Collections.singleton(view)));
        boolean scheduling = DatabaseDescriptor.getAutoRepairConfig().isAutoRepairSchedulingEnabled();
        runWithAllCompatibilityModes(mode -> {
            long timestamp = FBUtilities.timestampMicros();
            Mutation tableMutation = SchemaKeyspace.makeCreateTableMutation(keyspace, table, timestamp).build();
            Mutation viewMutation = SchemaKeyspace.makeCreateKeyspaceMutation(withView, timestamp).build();
            for (String schemaTable : new String[]{ SchemaKeyspaceTables.TABLES, SchemaKeyspaceTables.VIEWS })
            {
                // written where both the mode's layout and the live one have it, and in the 5.0 layouts only with
                // scheduling enabled, as 5.0 does
                boolean liveHasAutoRepair = hasColumn(Schema.instance.getTableMetadata(SchemaConstants.SCHEMA_KEYSPACE_NAME, schemaTable), "auto_repair");
                boolean layoutHasAutoRepair = hasColumn(SchemaKeyspace.metadata().tables.getNullable(schemaTable), "auto_repair");
                boolean expected = layoutHasAutoRepair && liveHasAutoRepair && (!mode.isBefore(6) || scheduling);
                Mutation mutation = SchemaKeyspaceTables.TABLES.equals(schemaTable) ? tableMutation : viewMutation;
                assertEquals("auto_repair written to " + schemaTable + " in mode " + mode, expected, writesColumn(mutation, schemaTable, "auto_repair"));
            }
        }, true);
    }

    @Test
    public void testMemtableClassConversionsInverses() throws Exception
    {
        TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE1, CF_STANDARD1);
        runWithAllCompatibilityModes(mode -> {
            for (String memtable : new String[]{ "trie_stage1", "trie_stage2", "trie_stage3", "persistent_memory" })
                checkInverses(table.unbuild().memtable(MemtableParams.get(memtable)).build());
        }, false);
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
        // the live tables keep the layout of the mode the node started in
        boolean liveHasDeterminism = hasColumn(Schema.instance.getTableMetadata(SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.FUNCTIONS), "deterministic");
        runWithAllCompatibilityModes(mode -> {
            Mutation mutation = SchemaKeyspace.makeCreateKeyspaceMutation(keyspace, FBUtilities.timestampMicros()).build();
            boolean hasDeterminism = liveHasDeterminism && mode != StorageCompatibilityMode.CASSANDRA_4 && mode != StorageCompatibilityMode.CASSANDRA_5;
            assertEquals("functions in mode " + mode, hasDeterminism, writesColumn(mutation, SchemaKeyspaceTables.FUNCTIONS, "deterministic"));
            assertEquals("aggregates in mode " + mode, hasDeterminism, writesColumn(mutation, SchemaKeyspaceTables.AGGREGATES, "deterministic"));
        }, true);
    }

    @Test
    public void testAggregateWithOtherStateFunctionReturnType()
    {
        UDFunction stateFunction = UDFunction.create(new FunctionName(KEYSPACE1, "state"),
                                                     Arrays.asList(ColumnIdentifier.getInterned("s", false), ColumnIdentifier.getInterned("v", false)),
                                                     Arrays.asList(AsciiType.instance, Int32Type.instance), BytesType.instance,
                                                     true, "java", "return null;", false, false, Collections.emptyList());
        UDAggregate aggregate = UDAggregate.create(Collections.singleton(stateFunction), new FunctionName(KEYSPACE1, "aggregate"),
                                                   Collections.singletonList(Int32Type.instance), AsciiType.instance,
                                                   stateFunction.name(), null, AsciiType.instance, AsciiType.instance.decompose("a"), false);
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(KEYSPACE1)
                                                   .withSwapped(UserFunctions.builder().add(stateFunction, aggregate).build());

        Mutation mutation = SchemaKeyspace.makeCreateKeyspaceMutation(keyspace, FBUtilities.timestampMicros()).build();
        assertEquals("ascii", writtenValue(mutation, SchemaKeyspaceTables.AGGREGATES, "state_type"));
        assertEquals("'a'", writtenValue(mutation, SchemaKeyspaceTables.AGGREGATES, "initcond"));
    }

    @Test
    public void testMemtableMutation() throws Exception
    {
        TableMetadata original = Schema.instance.getTableMetadata(KEYSPACE1, CF_STANDARD1);
        TableMetadata table = original.unbuild()
                                      .params(TableParams.builder(original.params).memtable(MemtableParams.get("skiplist")).build())
                                      .build();
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(KEYSPACE1);
        runWithAllCompatibilityModes(mode -> {
            Mutation mutation = SchemaKeyspace.makeCreateTableMutation(keyspace, table, FBUtilities.timestampMicros()).build();
            Object memtable = writtenValue(mutation, SchemaKeyspaceTables.TABLES, "memtable");
            // CC4 stores the class map, Cassandra and CC5 the configuration key
            if (mode == StorageCompatibilityMode.HCD_1)
                assertEquals(mode.toString(), "SkipListMemtable", ((Map<?, ?>) memtable).get("class"));
            else
                assertEquals(mode.toString(), "skiplist", memtable);

            // CC4's TrieMemtable takes no parameters, such as the shards of the trie configuration
            Mutation trie = SchemaKeyspace.makeCreateTableMutation(keyspace, withMemtable(table, "trie"), FBUtilities.timestampMicros()).build();
            if (mode == StorageCompatibilityMode.HCD_1)
                assertEquals(mode.toString(), ImmutableMap.of("class", "TrieMemtable"), writtenValue(trie, SchemaKeyspaceTables.TABLES, "memtable"));

            // CC4 has no form for a sharded memtable
            Mutation sharded = SchemaKeyspace.makeCreateTableMutation(keyspace, withMemtable(table, "skiplist_sharded"), FBUtilities.timestampMicros()).build();
            if (mode == StorageCompatibilityMode.HCD_1)
                assertFalse(mode.toString(), writesColumn(sharded, SchemaKeyspaceTables.TABLES, "memtable"));
            else
                assertEquals(mode.toString(), "skiplist_sharded", writtenValue(sharded, SchemaKeyspaceTables.TABLES, "memtable"));
        }, true);
    }

    @Test
    public void testLayoutsKeptAfterRecordRemoved()
    {
        TableMetadata table = withMemtable(Schema.instance.getTableMetadata(KEYSPACE1, CF_STANDARD1), "skiplist");
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(KEYSPACE1);
        StorageCompatibilityMode original = DatabaseDescriptor.getStorageCompatibilityMode();
        File record = new File(DatabaseDescriptor.getMetadataDirectory(), UpgradeSourceRecord.FILE);
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_1);
            UpgradeSourceRecord.resetForTesting();
            validateSchemaTableMetadata(StorageCompatibilityMode.HCD_1);

            record.delete();
            validateSchemaTableMetadata(StorageCompatibilityMode.HCD_1);
            Mutation mutation = SchemaKeyspace.makeCreateTableMutation(keyspace, table, FBUtilities.timestampMicros()).build();
            assertEquals("SkipListMemtable", ((Map<?, ?>) writtenValue(mutation, SchemaKeyspaceTables.TABLES, "memtable")).get("class"));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(original);
            record.tryDelete();
            UpgradeSourceRecord.resetForTesting();
        }
    }

    private static TableMetadata withMemtable(TableMetadata table, String memtable)
    {
        return table.unbuild().params(TableParams.builder(table.params).memtable(MemtableParams.get(memtable)).build()).build();
    }

    @Test
    public void testColumnsMutation() throws Exception
    {
        TableMetadata original = Schema.instance.getTableMetadata(KEYSPACE1, CF_STANDARD1);
        TableMetadata altered = original.unbuild().addRegularColumn("added", Int32Type.instance).build();
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(KEYSPACE1);
        runWithAllCompatibilityModes(mode -> {
            TableMetadata columnsTable = SchemaKeyspace.metadata().tables.getNullable(SchemaKeyspaceTables.COLUMNS);
            long timestamp = FBUtilities.timestampMicros();
            for (Mutation mutation : new Mutation[]{ SchemaKeyspace.makeCreateTableMutation(keyspace, original, timestamp).build(),
                                                     SchemaKeyspace.makeUpdateTableMutation(keyspace, original, altered, timestamp).build(),
                                                     SchemaKeyspace.makeUpdateTableMutation(keyspace, altered, original, timestamp).build() })
                assertEquals(mode.toString(), columns(columnsTable), columns(mutation.getPartitionUpdate(columnsTable).metadata()));
        }, false);
    }

    @Test
    public void testLayoutsOfUpgradeSources() throws Exception
    {
        assertLayouts(StorageCompatibilityMode.CASSANDRA_4, APACHE_4_1);
        assertLayouts(StorageCompatibilityMode.CASSANDRA_5, withAutoRepairIfEnabled(APACHE_5_0));
        assertLayouts(StorageCompatibilityMode.HCD_1, CC5_IN_HCD_1);
        assertLayouts(StorageCompatibilityMode.HCD_2, withAutoRepairIfEnabled(CC5));
    }

    private static Map<String, String> withAutoRepairIfEnabled(Map<String, String> layouts)
    {
        if (!CassandraRelevantProperties.AUTOREPAIR_ENABLE.getBoolean())
            return layouts;
        Map<String, String> withAutoRepair = new HashMap<>(layouts);
        for (String table : new String[]{ SchemaKeyspaceTables.TABLES, SchemaKeyspaceTables.VIEWS })
            withAutoRepair.put(table, layouts.get(table).replace("PRIMARY KEY", "auto_repair frozen<map<text, text>>,PRIMARY KEY"));
        return withAutoRepair;
    }

    private static void assertLayouts(StorageCompatibilityMode mode, Map<String, String> layouts) throws Exception
    {
        runInLayoutsOf(mode, layoutMode -> {
            KeyspaceMetadata ksm = SchemaKeyspace.metadata();
            for (Map.Entry<String, String> layout : layouts.entrySet())
            {
                TableMetadata expected = CreateTableStatement.parse("CREATE TABLE " + layout.getKey() + " (" + layout.getValue(),
                                                                    SchemaConstants.SCHEMA_KEYSPACE_NAME)
                                                             .build();
                assertEquals(mode + " layouts in " + DatabaseDescriptor.getStorageCompatibilityMode() + " " + layout.getKey(),
                             columns(expected), columns(ksm.tables.getNullable(layout.getKey())));
            }
        });
    }

    private static Map<String, String> columns(TableMetadata table)
    {
        Map<String, String> columns = new TreeMap<>();
        for (ColumnMetadata column : table.columns())
            columns.put(column.name.toString(), column.kind + (column.isPrimaryKeyColumn() ? " " + column.position() : "") + " " + column.type.asCQL3Type());
        return columns;
    }

    private static Object writtenValue(Mutation mutation, String schemaTable, String column)
    {
        PartitionUpdate update = mutation.getPartitionUpdate(SchemaKeyspace.metadata().tables.getNullable(schemaTable));
        ColumnMetadata written = update.metadata().getColumn(ByteBufferUtil.bytes(column));
        try (UnfilteredRowIterator rows = update.unfilteredIterator())
        {
            Row row = (Row) rows.next();
            return written.type.compose(row.getCell(written).buffer());
        }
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

    /**
     * DataStax 5.0 sends its rows of a table this release doesn't have, such as the deletions of a dropped view's.
     */
    @Test
    public void testHiddenColumnsFromPeer() throws Exception
    {
        TableMetadata types = Schema.instance.getTableMetadata(SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.TYPES);
        PartitionUpdate.SimpleBuilder type = PartitionUpdate.simpleBuilder(types, "ks1");
        type.row("t").add("field_names", List.of("f")).add("field_types", List.of("int"));
        PartitionUpdate.SimpleBuilder hidden = PartitionUpdate.simpleBuilder(SchemaKeyspace.HiddenColumns, "ks1");
        hidden.row("mv", "v1").delete();
        PartitionUpdate.SimpleBuilder onlyHidden = PartitionUpdate.simpleBuilder(SchemaKeyspace.HiddenColumns, "ks2");
        onlyHidden.row("mv", "v1").add("kind", "regular").add("position", -1).add("type", "int");

        PartitionUpdate expected = type.build();
        Mutation.PartitionUpdateCollector both = new Mutation.PartitionUpdateCollector(SchemaConstants.SCHEMA_KEYSPACE_NAME, expected.partitionKey());
        both.add(expected);
        both.add(hidden.build());
        int version = MessagingService.VERSION_DS_20;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            SchemaMutationsSerializer.instance.serialize(List.of(both.build(), new Mutation(onlyHidden.build())), out, version);
            Collection<Mutation> mutations = SchemaMutationsSerializer.instance.deserialize(new DataInputBuffer(out.toByteArray()), version);
            assertEquals(1, mutations.size());
            Mutation mutation = mutations.iterator().next();
            assertEquals(1, mutation.getPartitionUpdates().size());
            assertEquals(expected, mutation.getPartitionUpdate(types));
        }
    }

    @Test
    public void testSystemDistributedTableOfMissingType()
    {
        KeyspaceMetadata loaded = loadWithTableOfMissingType("nodesync_status");
        assertNull(loaded.getTableOrViewNullable("nodesync_status"));
        assertNotNull(loaded.getTableOrViewNullable("without_type"));

        assertThatThrownBy(() -> loadWithTableOfMissingType(SystemDistributedKeyspace.REPAIR_HISTORY)).isInstanceOf(InvalidRequestException.class)
                                                                                                     .hasMessage("Unknown type system_distributed.a_type");
    }

    /** Loads system_distributed from schema rows without the type that the given table uses. */
    private static KeyspaceMetadata loadWithTableOfMissingType(String table)
    {
        String keyspace = SchemaConstants.DISTRIBUTED_KEYSPACE_NAME;
        Types types = Types.of(new UserType(keyspace,
                                            bytes("a_type"),
                                            Collections.singletonList(FieldIdentifier.forUnquoted("a")),
                                            Collections.singletonList(Int32Type.instance),
                                            true));
        Tables tables = Tables.of(CreateTableStatement.parse("CREATE TABLE " + table + " (k int PRIMARY KEY, v frozen<a_type>)", keyspace, types).build(),
                                  CreateTableStatement.parse("CREATE TABLE without_type (k int PRIMARY KEY, v int)", keyspace).build());
        KeyspaceMetadata metadata = KeyspaceMetadata.create(keyspace, KeyspaceParams.simple(1), tables, Views.none(), Types.none(), UserFunctions.none());
        Collection<Mutation> mutations = SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.none(), Keyspaces.of(metadata)),
                                                                                     FBUtilities.timestampMicros());
        return SchemaKeyspace.fetchKeyspaces(Collections.singleton(keyspace), mutations, true).getNullable(keyspace);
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
