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
package org.apache.cassandra.schema;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import javax.annotation.concurrent.NotThreadSafe;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.MapDifference;
import com.google.common.collect.Maps;

import org.antlr.runtime.RecognitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQL3Type;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.cql3.functions.FunctionName;
import org.apache.cassandra.cql3.functions.ScalarFunction;
import org.apache.cassandra.cql3.functions.UDAggregate;
import org.apache.cassandra.cql3.functions.UDFunction;
import org.apache.cassandra.cql3.functions.UserFunction;
import org.apache.cassandra.cql3.functions.masking.ColumnMask;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.cql3.terms.Term;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Digest;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.EmptyType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionIterators;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.SingletonUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.RowIterators;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.ColumnMetadata.ClusteringOrder;
import org.apache.cassandra.schema.Keyspaces.KeyspacesDiff;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.accord.topology.FastPathStrategy;
import org.apache.cassandra.service.reads.SpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.repair.ReadRepairStrategy;
import org.apache.cassandra.tcm.migration.UpgradeSourceRecord;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.Simulate;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.lang.String.format;
import static java.util.stream.Collectors.toList;
import static java.util.stream.Collectors.toSet;
import static org.apache.cassandra.config.CassandraRelevantProperties.AUTOREPAIR_ENABLE;
import static org.apache.cassandra.config.CassandraRelevantProperties.IGNORE_CORRUPTED_SCHEMA_TABLES;
import static org.apache.cassandra.config.CassandraRelevantProperties.UNSAFE_SYSTEM;
import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.apache.cassandra.cql3.QueryProcessor.executeOnceInternal;
import static org.apache.cassandra.schema.ColumnMetadata.NO_UNIQUE_ID;
import static org.apache.cassandra.schema.SchemaKeyspaceTables.AGGREGATES;
import static org.apache.cassandra.schema.SchemaKeyspaceTables.ALL;
import static org.apache.cassandra.schema.SchemaKeyspaceTables.COLUMNS;
import static org.apache.cassandra.schema.SchemaKeyspaceTables.COLUMN_MASKS;
import static org.apache.cassandra.schema.SchemaKeyspaceTables.DROPPED_COLUMNS;
import static org.apache.cassandra.schema.SchemaKeyspaceTables.FUNCTIONS;
import static org.apache.cassandra.schema.SchemaKeyspaceTables.INDEXES;
import static org.apache.cassandra.schema.SchemaKeyspaceTables.KEYSPACES;
import static org.apache.cassandra.schema.SchemaKeyspaceTables.TABLES;
import static org.apache.cassandra.schema.SchemaKeyspaceTables.TRIGGERS;
import static org.apache.cassandra.schema.SchemaKeyspaceTables.TYPES;
import static org.apache.cassandra.schema.SchemaKeyspaceTables.VIEWS;
import static org.apache.cassandra.utils.LocalizeString.toLowerCaseLocalized;
import static org.apache.cassandra.utils.LocalizeString.toUpperCaseLocalized;
import static org.apache.cassandra.utils.Simulate.With.GLOBAL_CLOCK;

/**
 * system_schema.* tables and methods for manipulating them.
 *
 * Please notice this class is _not_ thread safe and all methods which reads or updates the data in schema keyspace
 * should be accessed only from the implementation of {SchemaUpdateHandler} in synchronized blocks.
 */
@NotThreadSafe
public final class SchemaKeyspace
{
    private SchemaKeyspace()
    {
    }

    private static final Logger logger = LoggerFactory.getLogger(SchemaKeyspace.class);

    private static final boolean IGNORE_CORRUPTED_SCHEMA_TABLES_PROPERTY_VALUE = IGNORE_CORRUPTED_SCHEMA_TABLES.getBoolean();

    /**
     * The tables to which we added the cdc column. This is used in {@link #makeUpdateForSchema} below to make sure we skip that
     * column is cdc is disabled as the columns breaks pre-cdc to post-cdc upgrades (typically, 3.0 -> 3.X).
     */
    private static final Set<String> TABLES_WITH_CDC_ADDED = ImmutableSet.of(SchemaKeyspaceTables.TABLES, SchemaKeyspaceTables.VIEWS);

    // set while keyspaces are fetched from rows merged with mutations that aren't written
    private static final ThreadLocal<MergedRows> mergedRows = new ThreadLocal<>();

    /**
     * The columns some storage compatibility modes write to a schema table that the layouts of other modes lack. Each
     * layout records the ones it lacks as dropped, so that the cells of sstables and commit log segments written in
     * another mode are skipped instead of failing deserialization.
     */
    private static final Map<String, Map<String, AbstractType<?>>> COLUMNS_OF_OTHER_LAYOUTS =
        ImmutableMap.of(KEYSPACES, ImmutableMap.of("fast_path", MapType.getInstance(UTF8Type.instance, UTF8Type.instance, false)),
                        TABLES, ImmutableMap.of("allow_auto_snapshot", BooleanType.instance,
                                                "incremental_backups", BooleanType.instance,
                                                "fast_path", MapType.getInstance(UTF8Type.instance, UTF8Type.instance, false),
                                                "auto_repair", MapType.getInstance(UTF8Type.instance, UTF8Type.instance, false)),
                        VIEWS, ImmutableMap.of("allow_auto_snapshot", BooleanType.instance,
                                               "incremental_backups", BooleanType.instance,
                                               "auto_repair", MapType.getInstance(UTF8Type.instance, UTF8Type.instance, false)));

    private static final TableMetadata Keyspaces =
        parse(KEYSPACES,
              "keyspace definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "durable_writes boolean,"
              + "replication frozen<map<text, text>>,"
              + "fast_path frozen<map<text, text>>,"
              + "graph_engine text,"
              + "PRIMARY KEY ((keyspace_name)))");

    // CC4 and CC5 schema without fast_path
    // Used in the layouts of HCD_1 and HCD_2 to support downgrade to CC4 or CC5
    private static final TableMetadata KeyspacesLegacy =
        parse(KEYSPACES,
              "keyspace definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "durable_writes boolean,"
              + "replication frozen<map<text, text>>,"
              + "graph_engine text,"
              + "PRIMARY KEY ((keyspace_name)))");

    // CC4-compatible schema with memtable as frozen<map<text, text>>
    // Used in the layout of HCD_1 to support downgrade to CC4
    private static final TableMetadata TablesLegacy =
        parse(TABLES,
              "table definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "table_name text,"
              + "allow_auto_snapshot boolean,"
              + "bloom_filter_fp_chance double,"
              + "caching frozen<map<text, text>>,"
              + "comment text,"
              + "compaction frozen<map<text, text>>,"
              + "compression frozen<map<text, text>>,"
              + "memtable frozen<map<text, text>>," // CC4 format for downgrade compatibility
              + "crc_check_chance double,"
              + "dclocal_read_repair_chance double," // no longer used, left for drivers' sake
              + "default_time_to_live int,"
              + "extensions frozen<map<text, blob>>,"
              + "flags frozen<set<text>>," // SUPER, COUNTER, DENSE, COMPOUND
              + "gc_grace_seconds int,"
              + "incremental_backups boolean,"
              + "id uuid,"
              + "max_index_interval int,"
              + "memtable_flush_period_in_ms int,"
              + "min_index_interval int,"
              + "nodesync frozen<map<text, text>>,"
              + "read_repair_chance double," // no longer used, left for drivers' sake
              + "speculative_retry text,"
              + "additional_write_policy text,"
              + "cdc boolean,"
              + "read_repair text,"
              + "PRIMARY KEY ((keyspace_name), table_name))");

    // CC5 schema with memtable as text, without fast_path; auto_repair only with AUTOREPAIR_ENABLE, as in DataStax 5.0
    // Used in the layout of HCD_2 to support downgrade to CC5
    private static final TableMetadata TablesCC5 =
        parse(TABLES,
              "table definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "table_name text,"
              + "allow_auto_snapshot boolean,"
              + "bloom_filter_fp_chance double,"
              + "caching frozen<map<text, text>>,"
              + "comment text,"
              + "compaction frozen<map<text, text>>,"
              + "compression frozen<map<text, text>>,"
              + "memtable text," // CC5 format
              + "crc_check_chance double,"
              + "dclocal_read_repair_chance double," // no longer used, left for drivers' sake
              + "default_time_to_live int,"
              + "extensions frozen<map<text, blob>>,"
              + "flags frozen<set<text>>," // SUPER, COUNTER, DENSE, COMPOUND
              + "gc_grace_seconds int,"
              + "incremental_backups boolean,"
              + "id uuid,"
              + "max_index_interval int,"
              + "memtable_flush_period_in_ms int,"
              + "min_index_interval int,"
              + "nodesync frozen<map<text, text>>,"
              + "read_repair_chance double," // no longer used, left for drivers' sake
              + "speculative_retry text,"
              + "additional_write_policy text,"
              + "cdc boolean,"
              + "read_repair text,"
              + (AUTOREPAIR_ENABLE.getBoolean() ? "auto_repair frozen<map<text, text>>," : "")
              + "PRIMARY KEY ((keyspace_name), table_name))");

    // CC5 schema with memtable as text, with fast_path and auto_repair
    // Used in the layouts of UPGRADING and NONE
    private static final TableMetadata Tables =
        parse(TABLES,
              "table definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "table_name text,"
              + "allow_auto_snapshot boolean,"
              + "bloom_filter_fp_chance double,"
              + "caching frozen<map<text, text>>,"
              + "comment text,"
              + "compaction frozen<map<text, text>>,"
              + "compression frozen<map<text, text>>,"
              + "memtable text," // CC5 format
              + "crc_check_chance double,"
              + "dclocal_read_repair_chance double," // no longer used, left for drivers' sake
              + "default_time_to_live int,"
              + "extensions frozen<map<text, blob>>,"
              + "flags frozen<set<text>>," // SUPER, COUNTER, DENSE, COMPOUND
              + "gc_grace_seconds int,"
              + "incremental_backups boolean,"
              + "id uuid,"
              + "max_index_interval int,"
              + "memtable_flush_period_in_ms int,"
              + "min_index_interval int,"
              + "nodesync frozen<map<text, text>>,"
              + "read_repair_chance double," // no longer used, left for drivers' sake
              + "speculative_retry text,"
              + "additional_write_policy text,"
              + "cdc boolean,"
              + "read_repair text,"
              + "fast_path frozen<map<text, text>>,"
              + "auto_repair frozen<map<text, text>>,"
              + "PRIMARY KEY ((keyspace_name), table_name))");

    private static final TableMetadata Columns =
        parse(COLUMNS,
              "column definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "table_name text,"
              + "column_name text,"
              + "clustering_order text,"
              + "column_name_bytes blob,"
              + "kind text,"
              + "position int,"
              + "type text,"
              + "required_for_liveness boolean,"
              + "PRIMARY KEY ((keyspace_name), table_name, column_name))");

    /**
     * The table in which DataStax 5.0 keeps the hidden columns of the views in DSE's format. This release doesn't have it,
     * and only needs the definition to read past its rows in the schema of a DataStax 5.0 node. These are deletions once
     * the views are dropped there.
     */
    static final TableMetadata HiddenColumns =
        parse("hidden_columns",
              "hidden column definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "table_name text,"
              + "column_name text,"
              + "clustering_order text,"
              + "column_name_bytes blob,"
              + "kind text,"
              + "position int,"
              + "type text,"
              + "required_for_liveness boolean,"
              + "PRIMARY KEY ((keyspace_name), table_name, column_name))");

    private static final TableMetadata ColumnMasks =
    parse(COLUMN_MASKS,
          "column dynamic data masks",
          "CREATE TABLE %s ("
          + "keyspace_name text,"
          + "table_name text,"
          + "column_name text,"
          + "function_keyspace text,"
          + "function_name text,"
          + "function_argument_types frozen<list<text>>,"
          + "function_argument_values frozen<list<text>>,"
          + "function_argument_nulls frozen<list<boolean>>," // arguments that are null
          + "PRIMARY KEY ((keyspace_name), table_name, column_name))");

    private static final TableMetadata DroppedColumns =
        parse(DROPPED_COLUMNS,
              "dropped column registry",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "table_name text,"
              + "column_name text,"
              + "dropped_time timestamp,"
              + "kind text,"
              + "type text,"
              + "PRIMARY KEY ((keyspace_name), table_name, column_name))");

    private static final TableMetadata Triggers =
        parse(TRIGGERS,
              "trigger definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "table_name text,"
              + "trigger_name text,"
              + "options frozen<map<text, text>>,"
              + "PRIMARY KEY ((keyspace_name), table_name, trigger_name))");

    // CC4-compatible schema with memtable as frozen<map<text, text>>
    private static final TableMetadata ViewsLegacy =
        parse(VIEWS,
              "view definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "view_name text,"
              + "base_table_id uuid,"
              + "base_table_name text,"
              + "where_clause text,"
              + "allow_auto_snapshot boolean,"
              + "bloom_filter_fp_chance double,"
              + "caching frozen<map<text, text>>,"
              + "comment text,"
              + "compaction frozen<map<text, text>>,"
              + "compression frozen<map<text, text>>,"
              + "memtable frozen<map<text, text>>," // CC4 format for downgrade compatibility
              + "crc_check_chance double,"
              + "dclocal_read_repair_chance double," // no longer used, left for drivers' sake
              + "default_time_to_live int,"
              + "extensions frozen<map<text, blob>>,"
              + "gc_grace_seconds int,"
              + "incremental_backups boolean,"
              + "id uuid,"
              + "include_all_columns boolean,"
              + "max_index_interval int,"
              + "memtable_flush_period_in_ms int,"
              + "min_index_interval int,"
              + "nodesync frozen<map<text, text>>,"
              + "read_repair_chance double," // no longer used, left for drivers' sake
              + "speculative_retry text,"
              + "additional_write_policy text,"
              + "cdc boolean,"
              + "version int,"
              + "read_repair text,"
              + "PRIMARY KEY ((keyspace_name), view_name))");

    // CC5 schema with memtable as text; auto_repair only with AUTOREPAIR_ENABLE, as in DataStax 5.0
    private static final TableMetadata ViewsCC5 =
        parse(VIEWS,
              "view definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "view_name text,"
              + "base_table_id uuid,"
              + "base_table_name text,"
              + "where_clause text,"
              + "allow_auto_snapshot boolean,"
              + "bloom_filter_fp_chance double,"
              + "caching frozen<map<text, text>>,"
              + "comment text,"
              + "compaction frozen<map<text, text>>,"
              + "compression frozen<map<text, text>>,"
              + "memtable text," // CC5 format
              + "crc_check_chance double,"
              + "dclocal_read_repair_chance double," // no longer used, left for drivers' sake
              + "default_time_to_live int,"
              + "extensions frozen<map<text, blob>>,"
              + "gc_grace_seconds int,"
              + "incremental_backups boolean,"
              + "id uuid,"
              + "include_all_columns boolean,"
              + "max_index_interval int,"
              + "memtable_flush_period_in_ms int,"
              + "min_index_interval int,"
              + "nodesync frozen<map<text, text>>,"
              + "read_repair_chance double," // no longer used, left for drivers' sake
              + "speculative_retry text,"
              + "additional_write_policy text,"
              + "cdc boolean,"
              + "version int,"
              + "read_repair text,"
              + (AUTOREPAIR_ENABLE.getBoolean() ? "auto_repair frozen<map<text, text>>," : "")
              + "PRIMARY KEY ((keyspace_name), view_name))");

    // CC5 schema with memtable as text, with auto_repair
    private static final TableMetadata Views =
        parse(VIEWS,
              "view definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "view_name text,"
              + "base_table_id uuid,"
              + "base_table_name text,"
              + "where_clause text,"
              + "allow_auto_snapshot boolean,"
              + "bloom_filter_fp_chance double,"
              + "caching frozen<map<text, text>>,"
              + "comment text,"
              + "compaction frozen<map<text, text>>,"
              + "compression frozen<map<text, text>>,"
              + "memtable text," // CC5 format
              + "crc_check_chance double,"
              + "dclocal_read_repair_chance double," // no longer used, left for drivers' sake
              + "default_time_to_live int,"
              + "extensions frozen<map<text, blob>>,"
              + "gc_grace_seconds int,"
              + "incremental_backups boolean,"
              + "id uuid,"
              + "include_all_columns boolean,"
              + "max_index_interval int,"
              + "memtable_flush_period_in_ms int,"
              + "min_index_interval int,"
              + "nodesync frozen<map<text, text>>,"
              + "read_repair_chance double," // no longer used, left for drivers' sake
              + "speculative_retry text,"
              + "additional_write_policy text,"
              + "cdc boolean,"
              + "version int,"
              + "read_repair text,"
              + "auto_repair frozen<map<text, text>>,"
              + "PRIMARY KEY ((keyspace_name), view_name))");

    private static final TableMetadata Indexes =
        parse(INDEXES,
              "secondary index definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "table_name text,"
              + "index_name text,"
              + "kind text,"
              + "options frozen<map<text, text>>,"
              + "PRIMARY KEY ((keyspace_name), table_name, index_name))");

    private static final TableMetadata Types =
        parse(TYPES,
              "user defined type definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "type_name text,"
              + "field_names frozen<list<text>>,"
              + "field_types frozen<list<text>>,"
              + "PRIMARY KEY ((keyspace_name), type_name))");

    private static final TableMetadata Functions =
        parse(FUNCTIONS,
              "user defined function definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "function_name text,"
              + "argument_types frozen<list<text>>,"
              + "argument_names frozen<list<text>>,"
              + "body text,"
              + "language text,"
              + "return_type text,"
              + "called_on_null_input boolean,"
              + "deterministic boolean,"
              + "monotonic boolean,"
              + "monotonic_on frozen<list<text>>,"
              + "PRIMARY KEY ((keyspace_name), function_name, argument_types))");

    private static final TableMetadata Aggregates =
        parse(AGGREGATES,
              "user defined aggregate definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "aggregate_name text,"
              + "argument_types frozen<list<text>>,"
              + "final_func text,"
              + "initcond text,"
              + "return_type text,"
              + "state_func text,"
              + "state_type text,"
              + "deterministic boolean,"
              + "PRIMARY KEY ((keyspace_name), aggregate_name, argument_types))");

    // Cassandra 5.0 schema, without the DataStax columns; the tables and views have auto_repair only with
    // AUTOREPAIR_ENABLE
    // Used in the layouts of CASSANDRA_5, and CASSANDRA_4 except for tables and views, to support
    // downgrade to Cassandra
    private static final TableMetadata KeyspacesApache =
        parse(KEYSPACES,
              "keyspace definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "durable_writes boolean,"
              + "replication frozen<map<text, text>>,"
              + "PRIMARY KEY ((keyspace_name)))");

    private static final TableMetadata KeyspacesApache6 = apache6Layout(Keyspaces, "graph_engine");
    private static final TableMetadata TablesApache6 = apache6Layout(Tables, "nodesync");
    private static final TableMetadata ViewsApache6 = apache6Layout(Views, "nodesync", "version");

    private static TableMetadata apache6Layout(TableMetadata table, String... omitted)
    {
        TableMetadata.Builder builder = table.unbuild();
        for (String name : omitted)
        {
            // Retain the column ID and skip cells from another layout, as for recordDeprecatedSystemColumn.
            ColumnIdentifier id = ColumnIdentifier.getInterned(name, true);
            builder.removeRegularOrStaticColumn(id).recordColumnDrop(table.getColumn(id), Long.MAX_VALUE);
        }
        return builder.build();
    }

    private static final TableMetadata TablesApache =
        parse(TABLES, "table definitions", tablesApacheCql(true, AUTOREPAIR_ENABLE.getBoolean()));

    // Cassandra 4.1 schema, without the allow_auto_snapshot, incremental_backups and auto_repair columns 5.0 added,
    // whatever AUTOREPAIR_ENABLE
    private static final TableMetadata TablesCassandra4 =
        parse(TABLES, "table definitions", tablesApacheCql(false, false));


    private static final TableMetadata ColumnsApache =
        parse(COLUMNS,
              "column definitions",
              "CREATE TABLE %s ("
              + "keyspace_name text,"
              + "table_name text,"
              + "column_name text,"
              + "clustering_order text,"
              + "column_name_bytes blob,"
              + "kind text,"
              + "position int,"
              + "type text,"
              + "PRIMARY KEY ((keyspace_name), table_name, column_name))");

    private static final TableMetadata ViewsApache =
        parse(VIEWS, "view definitions", viewsApacheCql(true, AUTOREPAIR_ENABLE.getBoolean()));

    private static final TableMetadata ViewsCassandra4 =
        parse(VIEWS, "view definitions", viewsApacheCql(false, false));


    // Apache schema, without the deterministic and monotonic columns. The
    // columns are recorded as dropped, so cells written in other modes are ignored instead of failing deserialization
    private static final TableMetadata FunctionsCassandra4 =
        builder(FUNCTIONS,
                "user defined function definitions",
                "CREATE TABLE %s ("
                + "keyspace_name text,"
                + "function_name text,"
                + "argument_types frozen<list<text>>,"
                + "argument_names frozen<list<text>>,"
                + "body text,"
                + "language text,"
                + "return_type text,"
                + "called_on_null_input boolean,"
                + "PRIMARY KEY ((keyspace_name), function_name, argument_types))")
        .recordDeprecatedSystemColumn("deterministic", BooleanType.instance)
        .recordDeprecatedSystemColumn("monotonic", BooleanType.instance)
        .recordDeprecatedSystemColumn("monotonic_on", ListType.getInstance(UTF8Type.instance, false))
        .build();

    private static final TableMetadata AggregatesCassandra4 =
        builder(AGGREGATES,
                "user defined aggregate definitions",
                "CREATE TABLE %s ("
                + "keyspace_name text,"
                + "aggregate_name text,"
                + "argument_types frozen<list<text>>,"
                + "final_func text,"
                + "initcond text,"
                + "return_type text,"
                + "state_func text,"
                + "state_type text,"
                + "PRIMARY KEY ((keyspace_name), aggregate_name, argument_types))")
        .recordDeprecatedSystemColumn("deterministic", BooleanType.instance)
        .build();

    /**
     * Returns the list of schema table metadata based on current storage compatibility mode.
     */
    private static List<TableMetadata> allTableMetadata()
    {
        return ImmutableList.of(keyspacesTableMetadata(),
                                tablesTableMetadata(),
                                columnsTableMetadata(),
                                ColumnMasks,
                                Triggers,
                                DroppedColumns,
                                viewsTableMetadata(),
                                Types,
                                functionsTableMetadata(),
                                aggregatesTableMetadata(),
                                Indexes);
    }

    /*
     * The schema tables of each storage compatibility mode have the layouts of the versions it upgrades from: Cassandra
     * 4.1's in CASSANDRA_4 (whose other schema tables are the same in 5.0), Cassandra 5.0's in CASSANDRA_5, DataStax
     * 5.0's in HCD_1 (CC4's, with allow_auto_snapshot and incremental_backups) and HCD_2, Apache 6.0's in CASSANDRA_6
     * and the DataStax 6.0 layouts otherwise.
     * CASSANDRA_4 also keeps the column_masks table, which Cassandra 4.1 doesn't have; new masks are refused there.
     * A node with an UpgradeSourceRecord keeps the layouts of the recorded mode, whatever mode it starts in.
     */

    public static StorageCompatibilityMode layoutMode()
    {
        StorageCompatibilityMode source = UpgradeSourceRecord.atStartup();
        return source != null ? source : StorageCompatibilityMode.onDisk();
    }

    private static TableMetadata keyspacesTableMetadata()
    {
        StorageCompatibilityMode mode = layoutMode();
        if (mode == StorageCompatibilityMode.CASSANDRA_6)
            return KeyspacesApache6;
        if (isApacheCompatibilityMode(mode))
            return KeyspacesApache;
        return mode.isBefore(6) ? KeyspacesLegacy : Keyspaces;
    }

    private static TableMetadata tablesTableMetadata()
    {
        StorageCompatibilityMode mode = layoutMode();
        if (mode == StorageCompatibilityMode.CASSANDRA_4)
            return TablesCassandra4;
        if (mode == StorageCompatibilityMode.CASSANDRA_5)
            return TablesApache;
        if (mode == StorageCompatibilityMode.CASSANDRA_6)
            return TablesApache6;
        if (mode.storesMemtableAsMap())
            return TablesLegacy;
        return mode.isBefore(6) ? TablesCC5 : Tables;
    }

    private static TableMetadata columnsTableMetadata()
    {
        return isApacheCompatibilityMode(layoutMode()) ? ColumnsApache : Columns;
    }

    private static TableMetadata viewsTableMetadata()
    {
        StorageCompatibilityMode mode = layoutMode();
        if (mode == StorageCompatibilityMode.CASSANDRA_4)
            return ViewsCassandra4;
        if (mode == StorageCompatibilityMode.CASSANDRA_5)
            return ViewsApache;
        if (mode == StorageCompatibilityMode.CASSANDRA_6)
            return ViewsApache6;
        if (mode.storesMemtableAsMap())
            return ViewsLegacy;
        return mode.isBefore(6) ? ViewsCC5 : Views;
    }

    private static TableMetadata functionsTableMetadata()
    {
        return isApacheCompatibilityMode(layoutMode()) ? FunctionsCassandra4 : Functions;
    }

    private static TableMetadata aggregatesTableMetadata()
    {
        return isApacheCompatibilityMode(layoutMode()) ? AggregatesCassandra4 : Aggregates;
    }

    private static boolean isApacheCompatibilityMode(StorageCompatibilityMode mode)
    {
        return mode == StorageCompatibilityMode.CASSANDRA_4 || mode == StorageCompatibilityMode.CASSANDRA_5 || mode == StorageCompatibilityMode.CASSANDRA_6;
    }

    /**
     * Whether the Functions and Aggregates schema tables have the deterministic and monotonic columns.
     */
    public static boolean hasDeterminismColumns()
    {
        return isWritable(functionsTableMetadata(), "deterministic");
    }

    /**
     * Whether the Tables and Views schema tables have the auto_repair column.
     */
    public static boolean hasAutoRepairColumn()
    {
        return hasColumn(tablesTableMetadata(), "auto_repair");
    }

    private static String tablesApacheCql(boolean withFiveZeroColumns, boolean withAutoRepair)
    {
        return "CREATE TABLE %s ("
               + "keyspace_name text,"
               + "table_name text,"
               + (withFiveZeroColumns ? "allow_auto_snapshot boolean," : "")
               + "bloom_filter_fp_chance double,"
               + "caching frozen<map<text, text>>,"
               + "comment text,"
               + "compaction frozen<map<text, text>>,"
               + "compression frozen<map<text, text>>,"
               + "memtable text,"
               + "crc_check_chance double,"
               + "dclocal_read_repair_chance double," // no longer used, left for drivers' sake
               + "default_time_to_live int,"
               + "extensions frozen<map<text, blob>>,"
               + "flags frozen<set<text>>," // SUPER, COUNTER, DENSE, COMPOUND
               + "gc_grace_seconds int,"
               + (withFiveZeroColumns ? "incremental_backups boolean," : "")
               + "id uuid,"
               + "max_index_interval int,"
               + "memtable_flush_period_in_ms int,"
               + "min_index_interval int,"
               + "read_repair_chance double," // no longer used, left for drivers' sake
               + "speculative_retry text,"
               + "additional_write_policy text,"
               + "cdc boolean,"
               + "read_repair text,"
               + (withAutoRepair ? "auto_repair frozen<map<text, text>>," : "")
               + "PRIMARY KEY ((keyspace_name), table_name))";
    }

    private static String viewsApacheCql(boolean withFiveZeroColumns, boolean withAutoRepair)
    {
        return "CREATE TABLE %s ("
               + "keyspace_name text,"
               + "view_name text,"
               + "base_table_id uuid,"
               + "base_table_name text,"
               + "where_clause text,"
               + (withFiveZeroColumns ? "allow_auto_snapshot boolean," : "")
               + "bloom_filter_fp_chance double,"
               + "caching frozen<map<text, text>>,"
               + "comment text,"
               + "compaction frozen<map<text, text>>,"
               + "compression frozen<map<text, text>>,"
               + "memtable text,"
               + "crc_check_chance double,"
               + "dclocal_read_repair_chance double," // no longer used, left for drivers' sake
               + "default_time_to_live int,"
               + "extensions frozen<map<text, blob>>,"
               + "gc_grace_seconds int,"
               + (withFiveZeroColumns ? "incremental_backups boolean," : "")
               + "id uuid,"
               + "include_all_columns boolean,"
               + "max_index_interval int,"
               + "memtable_flush_period_in_ms int,"
               + "min_index_interval int,"
               + "read_repair_chance double," // no longer used, left for drivers' sake
               + "speculative_retry text,"
               + "additional_write_policy text,"
               + "cdc boolean,"
               + "read_repair text,"
               + (withAutoRepair ? "auto_repair frozen<map<text, text>>," : "")
               + "PRIMARY KEY ((keyspace_name), view_name))";
    }

    private static TableMetadata parse(String name, String description, String cql)
    {
        TableMetadata.Builder builder = builder(name, description, cql);
        COLUMNS_OF_OTHER_LAYOUTS.getOrDefault(name, ImmutableMap.of()).forEach((column, type) -> {
            if (builder.getColumn(ByteBufferUtil.bytes(column)) == null)
                builder.recordDeprecatedSystemColumn(column, type);
        });
        return builder.build();
    }

    private static TableMetadata.Builder builder(String name, String description, String cql)
    {
        return CreateTableStatement.parse(format(cql, name), SchemaConstants.SCHEMA_KEYSPACE_NAME)
                                   .id(TableId.forSystemTable(SchemaConstants.SCHEMA_KEYSPACE_NAME, name))
                                   .gcGraceSeconds((int) TimeUnit.DAYS.toSeconds(7))
                                   .memtableFlushPeriod((int) TimeUnit.HOURS.toMillis(1))
                                   .comment(description);
    }

    public static KeyspaceMetadata metadata()
    {
        return KeyspaceMetadata.create(SchemaConstants.SCHEMA_KEYSPACE_NAME, KeyspaceParams.local(), org.apache.cassandra.schema.Tables.of(allTableMetadata()));
    }

    public static Collection<Mutation> convertSchemaDiffToMutations(KeyspacesDiff diff, long timestamp)
    {
        Map<String, Mutation> mutations = new HashMap<>();

        diff.dropped.forEach(k -> mutations.put(k.name, makeDropKeyspaceMutation(k, timestamp).build()));
        diff.created.forEach(k -> mutations.put(k.name, makeCreateKeyspaceMutation(k, timestamp).build()));
        diff.altered.forEach(kd ->
        {
            KeyspaceMetadata ks = kd.after;

            Mutation.SimpleBuilder builder = makeCreateKeyspaceMutation(ks.name, ks.params, timestamp);

            kd.types.dropped.forEach(t -> addDropTypeToSchemaMutation(t, builder));
            kd.types.created.forEach(t -> addTypeToSchemaMutation(t, builder));
            kd.types.altered(Difference.SHALLOW).forEach(td -> addTypeToSchemaMutation(td.after, builder));

            kd.tables.dropped.forEach(t -> addDropTableToSchemaMutation(t, builder));
            kd.tables.created.forEach(t -> addTableToSchemaMutation(t, true, builder));
            kd.tables.altered(Difference.SHALLOW).forEach(td -> addAlterTableToSchemaMutation(td.before, td.after, builder));

            kd.views.dropped.forEach(v -> addDropViewToSchemaMutation(v, builder));
            kd.views.created.forEach(v -> addViewToSchemaMutation(v, true, builder));
            kd.views.altered(Difference.SHALLOW).forEach(vd -> addAlterViewToSchemaMutation(vd.before, vd.after, builder));

            kd.udfs.dropped.forEach(f -> addDropFunctionToSchemaMutation((UDFunction) f, builder));
            kd.udfs.created.forEach(f -> addFunctionToSchemaMutation((UDFunction) f, builder));
            kd.udfs.altered(Difference.SHALLOW).forEach(fd -> addFunctionToSchemaMutation(fd.after, builder));

            kd.udas.dropped.forEach(a -> addDropAggregateToSchemaMutation((UDAggregate) a, builder));
            kd.udas.created.forEach(a -> addAggregateToSchemaMutation((UDAggregate) a, builder));
            kd.udas.altered(Difference.SHALLOW).forEach(ad -> addAggregateToSchemaMutation(ad.after, builder));

            mutations.put(ks.name, builder.build());
        });

        return mutations.values();
    }

    /**
     * Add entries to system_schema.* for the hardcoded system keyspaces
     */
    @Simulate(with = GLOBAL_CLOCK)
    static void saveSystemKeyspacesSchema()
    {
        // the rows of this software's schema tables carry columns DSE lacks: keep DSE's rows for a rollback
        if (DseCompat.enabled())
        {
            logger.info("storage_compatibility_mode {}: the schema rows of the local system keyspaces stay as DSE " +
                        "wrote them", DatabaseDescriptor.getStorageCompatibilityMode());
            return;
        }
        KeyspaceMetadata system = Schema.instance.getKeyspaceMetadata(SchemaConstants.SYSTEM_KEYSPACE_NAME);
        KeyspaceMetadata schema = Schema.instance.getKeyspaceMetadata(SchemaConstants.SCHEMA_KEYSPACE_NAME);

        long timestamp = FBUtilities.timestampMicros();

        // delete old, possibly obsolete entries in schema tables
        for (String schemaTable : ALL)
        {
            String query = String.format("DELETE FROM %s.%s USING TIMESTAMP ? WHERE keyspace_name = ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, schemaTable);
            for (String systemKeyspace : Schema.instance.localKeyspaces().names())
                executeOnceInternal(query, timestamp, systemKeyspace);
        }

        // (+1 to timestamp to make sure we don't get shadowed by the tombstones we just added)
        makeCreateKeyspaceMutation(system, timestamp + 1).build().apply();
        makeCreateKeyspaceMutation(schema, timestamp + 1).build().apply();
    }

    public static void truncate()
    {
        logger.debug("Truncating schema tables...");
        ALL.reverse().forEach(table -> getSchemaCFS(table).truncateBlocking());
    }

    private static void flush()
    {
        if (!UNSAFE_SYSTEM.getBoolean())
            ALL.forEach(table -> FBUtilities.waitOnFuture(getSchemaCFS(table).forceFlush(ColumnFamilyStore.FlushReason.INTERNALLY_FORCED)));
    }

    /**
     * Read schema from system keyspace and calculate MD5 digest of every row, resulting digest
     * will be converted into UUID which would act as content-based version of the schema.
     * <p>
     * This is the schema version of a node before its first epoch, which DataStax 5.0 nodes compute the same way from
     * the same rows, and the version compared when initializing the CMS. Rows of the metadata keyspace, which an
     * earlier initialization may have left, are left out, as the schema of a node in gossip mode leaves the keyspace
     * out.
     */
    public static UUID calculateSchemaDigest()
    {
        Digest digest = Digest.forSchema();
        for (String table : ALL)
        {
            ReadCommand cmd = getReadCommandForTableSchema(table);
            try (ReadExecutionController executionController = cmd.executionController();
                 PartitionIterator schema = cmd.executeInternal(executionController))
            {
                digest(schema, digest);
            }
        }
        return UUID.nameUUIDFromBytes(digest.digest());
    }

    /**
     * The digest {@link #calculateSchemaDigest} would return after writing {@code mutations}, computed from the current
     * rows of the schema tables merged in memory with the mutations, or from the mutations alone if {@code replace}.
     */
    public static UUID calculateSchemaDigest(Collection<Mutation> mutations, boolean replace)
    {
        Digest digest = Digest.forSchema();
        for (String table : ALL)
        {
            ReadCommand cmd = getReadCommandForTableSchema(table);
            TableMetadata metadata = cmd.metadata();
            ColumnFilter columns = cmd.columnFilter();
            SortedMap<DecoratedKey, List<PartitionUpdate>> partitions = new TreeMap<>();
            if (!replace)
            {
                try (ReadExecutionController executionController = cmd.executionController();
                     UnfilteredPartitionIterator current = cmd.executeLocally(executionController))
                {
                    while (current.hasNext())
                    {
                        try (UnfilteredRowIterator partition = current.next())
                        {
                            partitions.computeIfAbsent(partition.partitionKey(), k -> new ArrayList<>()).add(PartitionUpdate.fromIterator(partition, columns));
                        }
                    }
                }
            }
            for (Mutation mutation : mutations)
            {
                PartitionUpdate update = mutation.getPartitionUpdate(metadata);
                if (update != null)
                    partitions.computeIfAbsent(update.partitionKey(), k -> new ArrayList<>()).add(update);
            }

            List<UnfilteredPartitionIterator> merged = new ArrayList<>(partitions.size());
            for (List<PartitionUpdate> updates : partitions.values())
                merged.add(new SingletonUnfilteredPartitionIterator(PartitionUpdate.merge(updates).unfilteredIterator(columns, Slices.ALL, false)));
            if (merged.isEmpty())
                continue;
            try (PartitionIterator schema = UnfilteredPartitionIterators.filter(UnfilteredPartitionIterators.concat(merged), cmd.nowInSec()))
            {
                digest(schema, digest);
            }
        }
        return UUID.nameUUIDFromBytes(digest.digest());
    }

    private static void digest(PartitionIterator schema, Digest digest)
    {
        while (schema.hasNext())
        {
            try (RowIterator partition = schema.next())
            {
                if (!isSystemKeyspaceSchemaPartition(partition.partitionKey()) && !isMetadataKeyspaceSchemaPartition(partition.partitionKey()))
                    RowIterators.digest(partition, digest);
            }
        }
    }

    /**
     * @param schemaTableName The name of the table responsible for part of the schema
     * @return CFS responsible to hold low-level serialized schema
     */
    private static ColumnFamilyStore getSchemaCFS(String schemaTableName)
    {
        return Keyspace.open(SchemaConstants.SCHEMA_KEYSPACE_NAME).getColumnFamilyStore(schemaTableName);
    }

    /**
     * @param schemaTableName The name of the table responsible for part of the schema.
     * @return low-level schema representation
     */
    private static ReadCommand getReadCommandForTableSchema(String schemaTableName)
    {
        ColumnFamilyStore cfs = getSchemaCFS(schemaTableName);
        return PartitionRangeReadCommand.allDataRead(cfs.metadata(), FBUtilities.nowInSeconds());
    }

    /**
     * The rows of the schema tables as mutations, without those of the local system keyspaces and of the metadata
     * keyspace, as {@link #calculateSchemaDigest} leaves them out.
     */
    public static Collection<Mutation> convertSchemaToMutations()
    {
        Map<DecoratedKey, Mutation.PartitionUpdateCollector> mutationMap = new HashMap<>();

        for (String table : ALL)
            convertSchemaToMutations(mutationMap, table);

        return mutationMap.values().stream().map(Mutation.PartitionUpdateCollector::build).collect(Collectors.toList());
    }

    private static void convertSchemaToMutations(Map<DecoratedKey, Mutation.PartitionUpdateCollector> mutationMap, String schemaTableName)
    {
        ReadCommand cmd = getReadCommandForTableSchema(schemaTableName);
        try (ReadExecutionController executionController = cmd.executionController();
             UnfilteredPartitionIterator iter = cmd.executeLocally(executionController))
        {
            while (iter.hasNext())
            {
                try (UnfilteredRowIterator partition = iter.next())
                {
                    if (isSystemKeyspaceSchemaPartition(partition.partitionKey()) || isMetadataKeyspaceSchemaPartition(partition.partitionKey()))
                        continue;

                    DecoratedKey key = partition.partitionKey();
                    Mutation.PartitionUpdateCollector puCollector = mutationMap.computeIfAbsent(key, k -> new Mutation.PartitionUpdateCollector(SchemaConstants.SCHEMA_KEYSPACE_NAME, key));
                    puCollector.add(makeUpdateForSchema(partition, cmd.columnFilter()).withOnlyPresentColumns());
                }
            }
        }
    }

    /**
     * Creates a PartitionUpdate from a partition containing some schema table content.
     * This is mainly calling {@code PartitionUpdate.fromIterator} except for the fact that it deals with
     * the problem described in #12236.
     */
    private static PartitionUpdate makeUpdateForSchema(UnfilteredRowIterator partition, ColumnFilter filter)
    {
        // This method is used during schema migration tasks, and if cdc is disabled, we want to force excluding the
        // 'cdc' column from the TABLES/VIEWS schema table because it is problematic if received by older nodes (see #12236
        // and #12697). Otherwise though, we just simply "buffer" the content of the partition into a PartitionUpdate.
        if (DatabaseDescriptor.isCDCEnabled() || !TABLES_WITH_CDC_ADDED.contains(partition.metadata().name))
            return PartitionUpdate.fromIterator(partition, filter);

        // We want to skip the 'cdc' column. A simple solution for that is based on the fact that
        // 'PartitionUpdate.fromIterator()' will ignore any columns that are marked as 'fetched' but not 'queried'.
        ColumnFilter.Builder builder = ColumnFilter.allRegularColumnsBuilder(partition.metadata(), false);
        for (ColumnMetadata column : filter.fetchedColumns())
        {
            if (!column.name.toString().equals("cdc"))
                builder.add(column);
        }

        return PartitionUpdate.fromIterator(partition, builder.build());
    }

    private static boolean isSystemKeyspaceSchemaPartition(DecoratedKey partitionKey)
    {
        return SchemaConstants.isLocalSystemKeyspace(UTF8Type.instance.compose(partitionKey.getKey()));
    }

    private static boolean isMetadataKeyspaceSchemaPartition(DecoratedKey partitionKey)
    {
        return SchemaConstants.METADATA_KEYSPACE_NAME.equals(UTF8Type.instance.compose(partitionKey.getKey()));
    }

    /*
     * Schema entities to mutations
     */

    @SuppressWarnings("unchecked")
    private static DecoratedKey decorate(TableMetadata metadata, Object value)
    {
        return metadata.partitioner.decorateKey(metadata.partitionKeyType.decomposeUntyped(value));
    }

    private static Mutation.SimpleBuilder makeCreateKeyspaceMutation(String name, KeyspaceParams params, long timestamp)
    {
        TableMetadata keyspacesTable = keyspacesTableMetadata();
        Mutation.SimpleBuilder builder = Mutation.simpleBuilder(keyspacesTable.keyspace, decorate(keyspacesTable, name))
                                                 .timestamp(timestamp);

        Row.SimpleBuilder rowBuilder = builder.update(keyspacesTable)
                                              .row()
                                              .add(KeyspaceParams.Option.DURABLE_WRITES.toString(), params.durableWrites)
                                              .add(KeyspaceParams.Option.REPLICATION.toString(),
                                                   (params.replication.isMeta() ? params.replication.asNonMeta() : params.replication).asMap());

        if (isWritable(keyspacesTable, KeyspaceParams.Option.FAST_PATH.toString()))
            rowBuilder.add(KeyspaceParams.Option.FAST_PATH.toString(), params.fastPath.asMap());

        return builder;
    }

    @VisibleForTesting
    static Mutation.SimpleBuilder makeCreateKeyspaceMutation(KeyspaceMetadata keyspace, long timestamp)
    {
        Mutation.SimpleBuilder builder = makeCreateKeyspaceMutation(keyspace.name, keyspace.params, timestamp);

        keyspace.tables.forEach(table -> addTableToSchemaMutation(table, true, builder));
        keyspace.views.forEach(view -> addViewToSchemaMutation(view, true, builder));
        keyspace.types.forEach(type -> addTypeToSchemaMutation(type, builder));
        keyspace.userFunctions.udfs().forEach(udf -> addFunctionToSchemaMutation(udf, builder));
        keyspace.userFunctions.udas().forEach(uda -> addAggregateToSchemaMutation(uda, builder));

        return builder;
    }

    private static Mutation.SimpleBuilder makeDropKeyspaceMutation(KeyspaceMetadata keyspace, long timestamp)
    {
        Mutation.SimpleBuilder builder = Mutation.simpleBuilder(SchemaConstants.SCHEMA_KEYSPACE_NAME, decorate(keyspacesTableMetadata(), keyspace.name))
                                                 .timestamp(timestamp);

        for (TableMetadata schemaTable : allTableMetadata())
            builder.update(schemaTable).delete();

        return builder;
    }

    private static void addTypeToSchemaMutation(UserType type, Mutation.SimpleBuilder mutation)
    {
        mutation.update(Types)
                .row(type.getNameAsString())
                .add("field_names", type.fieldNames().stream().map(FieldIdentifier::toString).collect(toList()))
                .add("field_types", type.fieldTypes().stream()
                                         .map(field -> field == EmptyType.instance ? CQL3Type.NESTED_EMPTY_TYPE : field.asCQL3Type().toSchemaString())
                                         .collect(toList()));
    }

    private static void addDropTypeToSchemaMutation(UserType type, Mutation.SimpleBuilder builder)
    {
        builder.update(Types).row(type.name).delete();
    }

    @VisibleForTesting
    static Mutation.SimpleBuilder makeCreateTableMutation(KeyspaceMetadata keyspace, TableMetadata table, long timestamp)
    {
        // Include the serialized keyspace in case the target node missed a CREATE KEYSPACE migration (see CASSANDRA-5631).
        Mutation.SimpleBuilder builder = makeCreateKeyspaceMutation(keyspace.name, keyspace.params, timestamp);
        addTableToSchemaMutation(table, true, builder);
        return builder;
    }

    private static void addTableToSchemaMutation(TableMetadata table, boolean withColumnsAndTriggers, Mutation.SimpleBuilder builder)
    {
        Row.SimpleBuilder rowBuilder = builder.update(tablesTableMetadata())
                                              .row(table.name)
                                              .deletePrevious()
                                              .add("id", table.id.asUUID())
                                              .add("flags", TableMetadata.Flag.toStringSet(table.flags));

        addTableParamsToRowBuilder(table.params, rowBuilder, false);

        if (withColumnsAndTriggers)
        {
            for (ColumnMetadata column : table.columns())
                addColumnToSchemaMutation(table, column, builder);

            for (DroppedColumn column : table.droppedColumns.values())
                addDroppedColumnToSchemaMutation(table, column, builder);

            for (TriggerMetadata trigger : table.triggers)
                addTriggerToSchemaMutation(table, trigger, builder);

            for (IndexMetadata index : table.indexes)
                addIndexToSchemaMutation(table, index, builder);
        }
    }

    public static void addTableParamsToRowBuilder(TableParams params, Row.SimpleBuilder builder, boolean forView)
    {
        builder.add("bloom_filter_fp_chance", params.bloomFilterFpChance)
               .add("comment", params.comment)
               .add("dclocal_read_repair_chance", 0.0) // no longer used, left for drivers' sake
               .add("default_time_to_live", params.defaultTimeToLive)
               .add("gc_grace_seconds", params.gcGraceSeconds)
               .add("max_index_interval", params.maxIndexInterval)
               .add("memtable_flush_period_in_ms", params.memtableFlushPeriodInMs)
               .add("min_index_interval", params.minIndexInterval)
               .add("read_repair_chance", 0.0) // no longer used, left for drivers' sake
               .add("speculative_retry", params.speculativeRetry.toString())
               .add("additional_write_policy", params.additionalWritePolicy.toString())
               .add("crc_check_chance", params.crcCheckChance)
               .add("caching", params.caching.asMap())
               .add("compaction", params.compaction.asMap())
               .add("compression", params.compression.asMap())
               .add("read_repair", params.readRepair.toString())
               .add("extensions", params.extensions);

        // Only add CDC-enabled flag to schema if it's enabled on the node. This is to work around RTE's post-8099 if a 3.8+
        // node sends table schema to a < 3.8 versioned node with an unknown column.
        if (DatabaseDescriptor.isCDCEnabled())
            builder.add("cdc", params.cdc);

        // The schema tables have the layouts of the storage compatibility mode, see tablesTableMetadata()
        TableMetadata schemaTable = forView ? viewsTableMetadata() : tablesTableMetadata();

        // As above, only add the memtable column if the table uses a non-default memtable configuration to avoid RTE
        // in mixed operation with pre-4.1 versioned node during upgrades.
        // Write in CC4 format (map) in the HCD_1 layout, CC5 format (text) otherwise
        if (params.memtable != MemtableParams.DEFAULT)
        {
            StorageCompatibilityMode layoutMode = layoutMode();
            if (!layoutMode.storesMemtableAsMap())
            {
                builder.add("memtable", params.memtable.asSchemaValueText(layoutMode));
            }
            else
            {
                try
                {
                    builder.add("memtable", params.memtable.asSchemaValueMap(layoutMode));
                }
                catch (ConfigurationException e)
                {
                    // the rows then read back with the default memtable
                    NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, "cc4 memtable " + params.memtable.configurationKey(),
                                     1, TimeUnit.HOURS,
                                     "Not writing memtable configuration '{}' to the schema tables: their HCD_1 layout has no form for it",
                                     params.memtable.configurationKey());
                }
            }
        }

        // As above, only add the allow_auto_snapshot column if the value is not default (true) and
        // auto-snapshotting is enabled, to avoid RTE in pre-4.2 versioned node during upgrades
        if (!params.allowAutoSnapshot && isWritable(schemaTable, "allow_auto_snapshot"))
            builder.add("allow_auto_snapshot", false);

        // As above, only add the incremental_backups column if the value is not default (true) and
        // incremental_backups is enabled, to avoid RTE in pre-4.2 versioned node during upgrades
        if (!params.incrementalBackups && isWritable(schemaTable, "incremental_backups"))
            builder.add("incremental_backups", false);

        if (DatabaseDescriptor.getAccordTransactionsEnabled() && !forView && isWritable(schemaTable, "fast_path"))
            builder.add("fast_path", params.fastPath.asMap());

        // In the 5.0 layouts, only add the auto_repair column if the scheduler is enabled, as 5.0 does, so that the
        // schema digests agree with 5.0 nodes
        if (isWritable(schemaTable, "auto_repair")
            && (!layoutMode().isBefore(6)
                || (DatabaseDescriptor.getRawConfig() != null && DatabaseDescriptor.getAutoRepairConfig().isAutoRepairSchedulingEnabled())))
        {
            builder.add("auto_repair", params.autoRepair.asMap());
        }
    }

    private static boolean hasColumn(TableMetadata table, String name)
    {
        return table.getColumn(ByteBufferUtil.bytes(name)) != null;
    }

    /**
     * Whether the column can be written to the schema table: the table keeps the layout of the storage compatibility
     * mode the node started in, which may lack columns of the current mode's layout.
     */
    private static boolean isWritable(TableMetadata table, String name)
    {
        if (!hasColumn(table, name))
            return false;
        TableMetadata current = Schema.instance.getTableMetadata(table.id);
        return current == null || hasColumn(current, name);
    }

    private static void addAlterTableToSchemaMutation(TableMetadata oldTable, TableMetadata newTable, Mutation.SimpleBuilder builder)
    {
        addTableToSchemaMutation(newTable, false, builder);

        MapDifference<ByteBuffer, ColumnMetadata> columnDiff = Maps.difference(oldTable.columns, newTable.columns);

        // columns that are no longer needed
        for (ColumnMetadata column : columnDiff.entriesOnlyOnLeft().values())
            dropColumnFromSchemaMutation(oldTable, column, builder);

        // newly added columns
        for (ColumnMetadata column : columnDiff.entriesOnlyOnRight().values())
            addColumnToSchemaMutation(newTable, column, builder);

        // old columns with updated attributes
        for (ByteBuffer name : columnDiff.entriesDiffering().keySet())
            addColumnToSchemaMutation(newTable, newTable.getColumn(name), builder);

        // dropped columns
        MapDifference<ByteBuffer, DroppedColumn> droppedColumnDiff =
            Maps.difference(oldTable.droppedColumns, newTable.droppedColumns);

        // newly dropped columns
        for (DroppedColumn column : droppedColumnDiff.entriesOnlyOnRight().values())
            addDroppedColumnToSchemaMutation(newTable, column, builder);

        // columns added then dropped again
        for (ByteBuffer name : droppedColumnDiff.entriesDiffering().keySet())
            addDroppedColumnToSchemaMutation(newTable, newTable.droppedColumns.get(name), builder);

        MapDifference<String, TriggerMetadata> triggerDiff = triggersDiff(oldTable.triggers, newTable.triggers);

        // dropped triggers
        for (TriggerMetadata trigger : triggerDiff.entriesOnlyOnLeft().values())
            dropTriggerFromSchemaMutation(oldTable, trigger, builder);

        // newly created triggers
        for (TriggerMetadata trigger : triggerDiff.entriesOnlyOnRight().values())
            addTriggerToSchemaMutation(newTable, trigger, builder);

        MapDifference<String, IndexMetadata> indexesDiff = indexesDiff(oldTable.indexes, newTable.indexes);

        // dropped indexes
        for (IndexMetadata index : indexesDiff.entriesOnlyOnLeft().values())
            dropIndexFromSchemaMutation(oldTable, index, builder);

        // newly created indexes
        for (IndexMetadata index : indexesDiff.entriesOnlyOnRight().values())
            addIndexToSchemaMutation(newTable, index, builder);

        // updated indexes need to be updated
        for (MapDifference.ValueDifference<IndexMetadata> diff : indexesDiff.entriesDiffering().values())
            addUpdatedIndexToSchemaMutation(newTable, diff.rightValue(), builder);
    }

    @VisibleForTesting
    static Mutation.SimpleBuilder makeUpdateTableMutation(KeyspaceMetadata keyspace,
                                                          TableMetadata oldTable,
                                                          TableMetadata newTable,
                                                          long timestamp)
    {
        Mutation.SimpleBuilder builder = makeCreateKeyspaceMutation(keyspace.name, keyspace.params, timestamp);
        addAlterTableToSchemaMutation(oldTable, newTable, builder);
        return builder;
    }

    private static MapDifference<String, IndexMetadata> indexesDiff(Indexes before, Indexes after)
    {
        Map<String, IndexMetadata> beforeMap = new HashMap<>();
        before.forEach(i -> beforeMap.put(i.name, i));

        Map<String, IndexMetadata> afterMap = new HashMap<>();
        after.forEach(i -> afterMap.put(i.name, i));

        return Maps.difference(beforeMap, afterMap);
    }

    private static MapDifference<String, TriggerMetadata> triggersDiff(Triggers before, Triggers after)
    {
        Map<String, TriggerMetadata> beforeMap = new HashMap<>();
        before.forEach(t -> beforeMap.put(t.name, t));

        Map<String, TriggerMetadata> afterMap = new HashMap<>();
        after.forEach(t -> afterMap.put(t.name, t));

        return Maps.difference(beforeMap, afterMap);
    }

    private static void addDropTableToSchemaMutation(TableMetadata table, Mutation.SimpleBuilder builder)
    {
        builder.update(tablesTableMetadata()).row(table.name).delete();

        for (ColumnMetadata column : table.columns())
            dropColumnFromSchemaMutation(table, column, builder);

        for (TriggerMetadata trigger : table.triggers)
            dropTriggerFromSchemaMutation(table, trigger, builder);

        for (DroppedColumn column : table.droppedColumns.values())
            dropDroppedColumnFromSchemaMutation(table, column, builder);

        for (IndexMetadata index : table.indexes)
            dropIndexFromSchemaMutation(table, index, builder);
    }

    private static void addColumnToSchemaMutation(TableMetadata table, ColumnMetadata column, Mutation.SimpleBuilder builder)
    {
        AbstractType<?> type = column.type.unwrap();

        builder.update(columnsTableMetadata())
               .row(table.name, column.name.toString())
               .add("column_name_bytes", column.name.bytes)
               .add("kind", toLowerCaseLocalized(column.kind.toString()))
               .add("position", column.position())
               .add("clustering_order", toLowerCaseLocalized(column.clusteringOrder().toString()))
               .add("type", type.asCQL3Type().toSchemaString());

        ColumnMask mask = column.getMask();
        if (SchemaConstants.isReplicatedSystemKeyspace(table.keyspace))
        {
            // The propagation of system distributed keyspaces at startup can be problematic for old nodes without DDM,
            // since those won't know what to do with the mask mutations. Thus, we don't support DDM on those keyspaces.
            assert mask == null : "Dynamic data masking shouldn't be used on system distributed keyspaces";
        }
        else
        {
            Row.SimpleBuilder maskBuilder = builder.update(ColumnMasks).row(table.name, column.name.toString());

            if (mask == null)
            {
                maskBuilder.delete();
            }
            else
            {
                FunctionName maskFunctionName = mask.function.name();

                // Some arguments of the masking function can be null, but the CQL's list type that stores them doesn't
                // accept nulls, so we use a parallel list of booleans to store what arguments are null.
                List<AbstractType<?>> partialTypes = mask.partialArgumentTypes();
                List<ByteBuffer> partialValues = mask.partialArgumentValues();
                int numArgs = partialTypes.size();
                List<String> types = new ArrayList<>(numArgs);
                List<String> values = new ArrayList<>(numArgs);
                List<Boolean> nulls = new ArrayList<>(numArgs);
                for (int i = 0; i < numArgs; i++)
                {
                    AbstractType<?> argType = partialTypes.get(i);
                    types.add(argType.asCQL3Type().toSchemaString());

                    ByteBuffer argValue = partialValues.get(i);
                    boolean isNull = argValue == null;
                    nulls.add(isNull);
                    values.add(isNull ? "" : argType.getString(argValue));
                }

                maskBuilder.add("function_keyspace", maskFunctionName.keyspace)
                           .add("function_name", maskFunctionName.name)
                           .add("function_argument_types", types)
                           .add("function_argument_values", values)
                           .add("function_argument_nulls", nulls);
            }
        }
    }

    private static void dropColumnFromSchemaMutation(TableMetadata table, ColumnMetadata column, Mutation.SimpleBuilder builder)
    {
        // Note: we do want to use name.toString(), not name.bytes directly for backward compatibility (For CQL3, this won't make a difference).
        builder.update(columnsTableMetadata()).row(table.name, column.name.toString()).delete();
    }

    private static void addDroppedColumnToSchemaMutation(TableMetadata table, DroppedColumn column, Mutation.SimpleBuilder builder)
    {
        builder.update(DroppedColumns)
               .row(table.name, column.column.name.toString())
               .add("dropped_time", new Date(TimeUnit.MICROSECONDS.toMillis(column.droppedTime)))
               .add("type", column.column.type.asCQL3Type().toSchemaString())
               .add("kind", toLowerCaseLocalized(column.column.kind.toString()));
    }

    private static void dropDroppedColumnFromSchemaMutation(TableMetadata table, DroppedColumn column, Mutation.SimpleBuilder builder)
    {
        builder.update(DroppedColumns).row(table.name, column.column.name.toString()).delete();
    }

    private static void addTriggerToSchemaMutation(TableMetadata table, TriggerMetadata trigger, Mutation.SimpleBuilder builder)
    {
        builder.update(Triggers)
               .row(table.name, trigger.name)
               .add("options", Collections.singletonMap("class", trigger.classOption));
    }

    private static void dropTriggerFromSchemaMutation(TableMetadata table, TriggerMetadata trigger, Mutation.SimpleBuilder builder)
    {
        builder.update(Triggers).row(table.name, trigger.name).delete();
    }

    private static void addViewToSchemaMutation(ViewMetadata view, boolean includeColumns, Mutation.SimpleBuilder builder)
    {
        TableMetadata table = view.metadata;
        Row.SimpleBuilder rowBuilder = builder.update(viewsTableMetadata())
                                              .row(view.name())
                                              .deletePrevious()
                                              .add("include_all_columns", view.includeAllColumns)
                                              .add("base_table_id", view.baseTableId.asUUID())
                                              .add("base_table_name", view.baseTableName)
                                              .add("where_clause", view.whereClause.toCQLString())
                                              .add("id", table.id.asUUID());

        addTableParamsToRowBuilder(table.params, rowBuilder, true);

        if (includeColumns)
        {
            for (ColumnMetadata column : table.columns())
                addColumnToSchemaMutation(table, column, builder);

            for (DroppedColumn column : table.droppedColumns.values())
                addDroppedColumnToSchemaMutation(table, column, builder);
        }
    }

    private static void addDropViewToSchemaMutation(ViewMetadata view, Mutation.SimpleBuilder builder)
    {
        builder.update(viewsTableMetadata()).row(view.name()).delete();

        TableMetadata table = view.metadata;
        for (ColumnMetadata column : table.columns())
            dropColumnFromSchemaMutation(table, column, builder);
    }

    private static void addAlterViewToSchemaMutation(ViewMetadata before, ViewMetadata after, Mutation.SimpleBuilder builder)
    {
        addViewToSchemaMutation(after, false, builder);

        MapDifference<ByteBuffer, ColumnMetadata> columnDiff = Maps.difference(before.metadata.columns, after.metadata.columns);

        // columns that are no longer needed
        for (ColumnMetadata column : columnDiff.entriesOnlyOnLeft().values())
            dropColumnFromSchemaMutation(before.metadata, column, builder);

        // newly added columns
        for (ColumnMetadata column : columnDiff.entriesOnlyOnRight().values())
            addColumnToSchemaMutation(after.metadata, column, builder);

        // old columns with updated attributes
        for (ByteBuffer name : columnDiff.entriesDiffering().keySet())
            addColumnToSchemaMutation(after.metadata, after.metadata.getColumn(name), builder);
    }

    private static void addIndexToSchemaMutation(TableMetadata table, IndexMetadata index, Mutation.SimpleBuilder builder)
    {
        builder.update(Indexes)
               .row(table.name, index.name)
               .add("kind", index.kind.toString())
               .add("options", index.options);
    }

    private static void dropIndexFromSchemaMutation(TableMetadata table, IndexMetadata index, Mutation.SimpleBuilder builder)
    {
        builder.update(Indexes).row(table.name, index.name).delete();
    }

    private static void addUpdatedIndexToSchemaMutation(TableMetadata table,
                                                        IndexMetadata index,
                                                        Mutation.SimpleBuilder builder)
    {
        addIndexToSchemaMutation(table, index, builder);
    }

    private static void addFunctionToSchemaMutation(UDFunction function, Mutation.SimpleBuilder builder)
    {
        TableMetadata schemaTable = functionsTableMetadata();
        boolean withDeterminism = isWritable(schemaTable, "deterministic");
        Row.SimpleBuilder rowBuilder = builder.update(schemaTable).row(function.name().name, function.argumentsList());
        // the row may have deterministic and monotonic cells of an earlier definition
        if (!withDeterminism)
            rowBuilder.deletePrevious();
        rowBuilder.add("body", function.body())
                  .add("language", function.language())
                  .add("return_type", function.returnType().asCQL3Type().toSchemaString())
                  .add("called_on_null_input", function.isCalledOnNullInput())
                  .add("argument_names", function.argNames().stream().map((c) -> bbToString(c.bytes)).collect(toList()));
        if (withDeterminism)
        {
            rowBuilder.add("deterministic", function.isDeterministic())
                      .add("monotonic", function.isMonotonic())
                      .add("monotonic_on", function.monotonicOn().stream().map((c) -> bbToString(c.bytes)).collect(toList()));
        }
        addDropLegacyFunctionRowToSchemaMutation(schemaTable, function, builder);
    }

    public static String bbToString(ByteBuffer bb)
    {
        try
        {
            return ByteBufferUtil.string(bb);
        }
        catch (CharacterCodingException e)
        {
            throw new RuntimeException(e);
        }
    }

    private static void addDropFunctionToSchemaMutation(UDFunction function, Mutation.SimpleBuilder builder)
    {
        TableMetadata schemaTable = functionsTableMetadata();
        builder.update(schemaTable).row(function.name().name, function.argumentsList()).delete();
        addDropLegacyFunctionRowToSchemaMutation(schemaTable, function, builder);
    }

    private static void addAggregateToSchemaMutation(UDAggregate aggregate, Mutation.SimpleBuilder builder)
    {
        TableMetadata schemaTable = aggregatesTableMetadata();
        boolean withDeterminism = isWritable(schemaTable, "deterministic");
        Row.SimpleBuilder rowBuilder = builder.update(schemaTable).row(aggregate.name().name, aggregate.argumentsList());
        // the row may have a deterministic cell of an earlier definition
        if (!withDeterminism)
            rowBuilder.deletePrevious();
        rowBuilder.add("return_type", aggregate.returnType().asCQL3Type().toSchemaString())
                  .add("state_func", aggregate.stateFunction().name().name)
                  .add("state_type", aggregate.stateTypeToWrite().asCQL3Type().toSchemaString())
                  .add("final_func", aggregate.finalFunction() != null ? aggregate.finalFunction().name().name : null)
                  .add("initcond", aggregate.initialCondition() != null
                                   // must use the frozen state type here, as 'null' for unfrozen collections may mean 'empty'
                                   ? aggregate.stateTypeToWrite().freeze().asCQL3Type().toCQLLiteral(aggregate.initialCondition())
                                   : null);
        if (withDeterminism)
            rowBuilder.add("deterministic", aggregate.isDeterministic());
        addDropLegacyFunctionRowToSchemaMutation(schemaTable, aggregate, builder);
    }

    private static void addDropAggregateToSchemaMutation(UDAggregate aggregate, Mutation.SimpleBuilder builder)
    {
        TableMetadata schemaTable = aggregatesTableMetadata();
        builder.update(schemaTable).row(aggregate.name().name, aggregate.argumentsList()).delete();
        addDropLegacyFunctionRowToSchemaMutation(schemaTable, aggregate, builder);
    }

    /**
     * Earlier versions wrote the elements of vectors in schema type strings without their {@code frozen<>}, for example
     * {@code vector<tuple<int, int>, 2>} for {@code vector<frozen<tuple<int, int>>, 2>}. Function and aggregate rows are
     * keyed by their argument types, so the row such a version may have written for the function is deleted too.
     */
    private static void addDropLegacyFunctionRowToSchemaMutation(TableMetadata table,
                                                                 UserFunction function,
                                                                 Mutation.SimpleBuilder builder)
    {
        List<String> legacyArguments = new ArrayList<>(function.argTypes().size());
        for (AbstractType<?> type : function.argTypes())
            legacyArguments.add(legacySchemaString(type));
        if (!legacyArguments.equals(function.argumentsList()))
            builder.update(table).row(function.name().name, legacyArguments).delete();
    }

    private static String legacySchemaString(AbstractType<?> type)
    {
        if (type instanceof ReversedType)
            return legacySchemaString(((ReversedType<?>) type).baseType);

        if (type.isVector())
        {
            VectorType<?> vector = (VectorType<?>) type;
            return "vector<" + vector.elementType.asCQL3Type() + ", " + vector.dimension + '>';
        }

        String body;
        if (type instanceof ListType)
            body = "list<" + legacySchemaString(((ListType<?>) type).getElementsType()) + '>';
        else if (type instanceof SetType)
            body = "set<" + legacySchemaString(((SetType<?>) type).getElementsType()) + '>';
        else if (type instanceof MapType)
            body = "map<" + legacySchemaString(((MapType<?, ?>) type).getKeysType()) + ", " +
                   legacySchemaString(((MapType<?, ?>) type).getValuesType()) + '>';
        else if (type.isTuple() && !type.isUDT())
        {
            StringJoiner elements = new StringJoiner(", ", "tuple<", ">");
            for (AbstractType<?> element : type.subTypes())
                elements.add(legacySchemaString(element));
            body = elements.toString();
        }
        else
            return type.asCQL3Type().toSchemaString();
        return type.isMultiCell() ? body : "frozen<" + body + '>';
    }

    /*
     * Fetching schema
     */
    public static Keyspaces fetchNonSystemKeyspaces()
    {
        return fetchKeyspacesWithout(SchemaConstants.LOCAL_SYSTEM_KEYSPACE_NAMES);
    }

    private static Keyspaces fetchKeyspacesWithout(Set<String> excludedKeyspaceNames)
    {
        String query = format("SELECT keyspace_name FROM %s.%s", SchemaConstants.SCHEMA_KEYSPACE_NAME, KEYSPACES);

        Keyspaces keyspaces = org.apache.cassandra.schema.Keyspaces.NONE;
        for (UntypedResultSet.Row row : query(query))
        {
            String keyspaceName = row.getString("keyspace_name");
            if (!excludedKeyspaceNames.contains(keyspaceName))
                keyspaces = keyspaces.with(fetchKeyspace(keyspaceName));
        }
        return keyspaces;
    }

    private static KeyspaceMetadata fetchKeyspace(String keyspaceName)
    {
        KeyspaceParams params = fetchKeyspaceParams(keyspaceName);
        Types types = fetchTypes(keyspaceName);
        UserFunctions functions = fetchFunctions(keyspaceName, types);
        Tables tables = fetchTables(keyspaceName, types, functions);
        Views views = fetchViews(keyspaceName, types, functions);
        return KeyspaceMetadata.create(keyspaceName, params, tables, views, types, functions);
    }

    private static KeyspaceParams fetchKeyspaceParams(String keyspaceName)
    {
        String query = format("SELECT * FROM %s.%s WHERE keyspace_name = ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, KEYSPACES);

        UntypedResultSet.Row row = query(query, keyspaceName).one();
        boolean durableWrites = row.getBoolean(KeyspaceParams.Option.DURABLE_WRITES.toString());
        Map<String, String> replication = row.getFrozenTextMap(KeyspaceParams.Option.REPLICATION.toString());
        Map<String, String> fastPath = row.getFrozenTextMap(KeyspaceParams.Option.FAST_PATH.toString());
        KeyspaceParams params = KeyspaceParams.create(durableWrites, replication, fastPath);

        if (keyspaceName.equals(SchemaConstants.METADATA_KEYSPACE_NAME))
            params = new KeyspaceParams(params.durableWrites, params.replication.asMeta(), FastPathStrategy.simple());

        return params;
    }

    private static Types fetchTypes(String keyspaceName)
    {
        String query = format("SELECT * FROM %s.%s WHERE keyspace_name = ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, TYPES);

        Types.RawBuilder types = org.apache.cassandra.schema.Types.rawBuilder(keyspaceName);
        for (UntypedResultSet.Row row : query(query, keyspaceName))
        {
            String name = row.getString("type_name");
            List<String> fieldNames = row.getFrozenList("field_names", UTF8Type.instance);
            List<String> fieldTypes = row.getFrozenList("field_types", UTF8Type.instance);
            types.add(name, fieldNames, fieldTypes);
        }
        return types.build();
    }

    private static Tables fetchTables(String keyspaceName, Types types, UserFunctions functions)
    {
        String query = format("SELECT table_name FROM %s.%s WHERE keyspace_name = ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, TABLES);

        Tables.Builder tables = org.apache.cassandra.schema.Tables.builder();
        for (UntypedResultSet.Row row : query(query, keyspaceName))
        {
            String tableName = row.getString("table_name");
            try
            {
                tables.add(fetchTable(keyspaceName, tableName, types, functions));
            }
            catch (MissingColumns exc)
            {
                String errorMsg = String.format("No partition columns found for table %s.%s in %s.%s.  This may be due to " +
                                                "corruption or concurrent dropping and altering of a table. If this table is supposed " +
                                                "to be dropped, {}run the following query to cleanup: " +
                                                "\"DELETE FROM %s.%s WHERE keyspace_name = '%s' AND table_name = '%s'; " +
                                                "DELETE FROM %s.%s WHERE keyspace_name = '%s' AND table_name = '%s';\" " +
                                                "If the table is not supposed to be dropped, restore %s.%s sstables from backups.",
                                                keyspaceName, tableName, SchemaConstants.SCHEMA_KEYSPACE_NAME, COLUMNS,
                                                SchemaConstants.SCHEMA_KEYSPACE_NAME, TABLES, keyspaceName, tableName,
                                                SchemaConstants.SCHEMA_KEYSPACE_NAME, COLUMNS, keyspaceName, tableName,
                                                SchemaConstants.SCHEMA_KEYSPACE_NAME, COLUMNS);

                if (IGNORE_CORRUPTED_SCHEMA_TABLES_PROPERTY_VALUE)
                {
                    logger.error(errorMsg, "", exc);
                }
                else
                {
                    logger.error(errorMsg, "restart cassandra with -D{}=true and ", IGNORE_CORRUPTED_SCHEMA_TABLES.getKey());
                    throw exc;
                }
            }
            catch (InvalidRequestException exc)
            {
                // HCD 1.2 before 1.2.6 deleted the types of DSE's tables in system_distributed but kept the tables
                if (!SchemaConstants.DISTRIBUTED_KEYSPACE_NAME.equals(keyspaceName)
                    || SystemDistributedKeyspace.TABLE_NAMES.contains(tableName))
                    throw exc;

                logger.warn("Not loading table {}.{}: {}", keyspaceName, tableName, exc.getMessage());
            }
        }
        return tables.build();
    }

    private static TableMetadata fetchTable(String keyspaceName, String tableName, Types types, UserFunctions functions)
    {
        String query = String.format("SELECT * FROM %s.%s WHERE keyspace_name = ? AND table_name = ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, TABLES);
        UntypedResultSet rows = query(query, keyspaceName, tableName);
        if (rows.isEmpty())
            throw new RuntimeException(String.format("%s:%s not found in the schema definitions keyspace.", keyspaceName, tableName));
        UntypedResultSet.Row row = rows.one();

        Set<TableMetadata.Flag> flags = TableMetadata.Flag.fromStringSet(row.getFrozenSet("flags", UTF8Type.instance));
        boolean isCounter = flags.contains(TableMetadata.Flag.COUNTER);
        return TableMetadata.builder(keyspaceName, tableName, TableId.fromUUID(row.getUUID("id")))
                            .flags(flags)
                            .params(createTableParamsFromRow(row, keyspaceName, tableName))
                            .addColumns(fetchColumns(keyspaceName, tableName, types, functions, isCounter))
                            .droppedColumns(fetchDroppedColumns(keyspaceName, tableName, flags.contains(TableMetadata.Flag.COUNTER)))
                            .indexes(fetchIndexes(keyspaceName, tableName))
                            .triggers(fetchTriggers(keyspaceName, tableName))
                            .build();
    }

    /** The table parameters of a row of {@code system_schema.tables} or {@code system_schema.views}. */
    public static TableParams createTableParamsFromRow(UntypedResultSet.Row row, String keyspaceName, String tableName)
    {
        TableParams.Builder builder = TableParams.builder(SchemaConstants.SCHEMA_KEYSPACE_NAME)
                                                 .bloomFilterFpChance(row.getDouble("bloom_filter_fp_chance"))
                                                 .caching(CachingParams.fromMap(row.getFrozenTextMap("caching")))
                                                 .comment(row.getString("comment"))
                                                 .compaction(CompactionParams.fromMap(row.getFrozenTextMap("compaction")))
                                                 .compression(CompressionParams.fromStoredMap(row.getFrozenTextMap("compression"), keyspaceName, tableName))
                                                 // Handles CC4 upgrade compatibility
                                                 .memtable(MemtableParams.getWithCC4Fallback(row, "memtable"))
                                                 .defaultTimeToLive(row.getInt("default_time_to_live"))
                                                 .extensions(row.getFrozenMap("extensions", UTF8Type.instance, BytesType.instance))
                                                 .gcGraceSeconds(row.getInt("gc_grace_seconds"))
                                                 .maxIndexInterval(row.getInt("max_index_interval"))
                                                 .memtableFlushPeriodInMs(row.getInt("memtable_flush_period_in_ms"))
                                                 .minIndexInterval(row.getInt("min_index_interval"))
                                                 .crcCheckChance(row.getDouble("crc_check_chance"))
                                                 .speculativeRetry(SpeculativeRetryPolicy.fromString(row.getString("speculative_retry")))
                                                 .additionalWritePolicy(row.has("additional_write_policy") ?
                                                                        SpeculativeRetryPolicy.fromString(row.getString("additional_write_policy")) :
                                                                        SpeculativeRetryPolicy.fromString("99PERCENTILE"))
                                                 .cdc(row.has("cdc") && row.getBoolean("cdc"))
                                                 .readRepair(getReadRepairStrategy(row))
                                                 .fastPath(getFastPathStrategy(row));

        // allow_auto_snapshot column was introduced in 4.2
        if (row.has("allow_auto_snapshot"))
            builder.allowAutoSnapshot(row.getBoolean("allow_auto_snapshot"));

        // incremental_backups column was introduced in 4.2
        if (row.has("incremental_backups"))
            builder.incrementalBackups(row.getBoolean("incremental_backups"));

        // auto_repair column was introduced in 5.0.8
        if (row.has("auto_repair"))
        {
            builder.automatedRepair(AutoRepairParams.fromMap(row.getFrozenTextMap("auto_repair")));
        }

        return builder.build();
    }

    private static List<ColumnMetadata> fetchColumns(String keyspace, String table, Types types, UserFunctions functions, boolean isCounterTable)
    {
        String query = format("SELECT * FROM %s.%s WHERE keyspace_name = ? AND table_name = ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, COLUMNS);
        UntypedResultSet columnRows = query(query, keyspace, table);
        if (columnRows.isEmpty())
            throw new MissingColumns("Columns not found in schema table for " + keyspace + '.' + table);

        List<ColumnMetadata> columns = new ArrayList<>();
        columnRows.forEach(row -> columns.add(createColumnFromRow(row, types, functions, isCounterTable)));

        if (columns.stream().noneMatch(ColumnMetadata::isPartitionKey))
            throw new MissingColumns("No partition key columns found in schema table for " + keyspace + "." + table);

        return columns;
    }

    @VisibleForTesting
    public static ColumnMetadata createColumnFromRow(UntypedResultSet.Row row, Types types, UserFunctions functions, boolean isCounterTable)
    {
        String keyspace = row.getString("keyspace_name");
        String table = row.getString("table_name");

        ColumnMetadata.Kind kind = ColumnMetadata.Kind.valueOf(toUpperCaseLocalized(row.getString("kind")));

        int position = row.getInt("position");
        ClusteringOrder order = ClusteringOrder.valueOf(toUpperCaseLocalized(row.getString("clustering_order")));

        AbstractType<?> type = CQLTypeParser.parse(keyspace, row.getString("type"), types);
        if (order == ClusteringOrder.DESC)
            type = ReversedType.getInstance(type);

        ByteBuffer columnNameBytes = row.getBytes("column_name_bytes");
        type.validateForColumn(columnNameBytes, kind.isPrimaryKeyKind(), isCounterTable, false, true);

        ColumnIdentifier name = new ColumnIdentifier(columnNameBytes, row.getString("column_name"));
        if (type.hasSortedDuration(kind.isPrimaryKeyKind()))
            NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, "sorted duration " + keyspace + '.' + table + '.' + name,
                             1, TimeUnit.HOURS,
                             "Column {}.{}.{} of type {} has a duration in a sorted position. The type is accepted " +
                             "for existing data, but cannot be used in new schema.",
                             keyspace, table, name, type.asCQL3Type());

        ColumnMask mask = null;
        String query = format("SELECT * FROM %s.%s WHERE keyspace_name = ? AND table_name = ? AND column_name = ?",
                              SchemaConstants.SCHEMA_KEYSPACE_NAME, COLUMN_MASKS);
        UntypedResultSet columnMasks = query(query, keyspace, table, name.toString());
        if (!columnMasks.isEmpty())
        {
            UntypedResultSet.Row maskRow = columnMasks.one();
            FunctionName functionName = new FunctionName(maskRow.getString("function_keyspace"), maskRow.getString("function_name"));

            List<String> partialArgumentTypes = maskRow.getFrozenList("function_argument_types", UTF8Type.instance);
            List<AbstractType<?>> argumentTypes = new ArrayList<>(1 + partialArgumentTypes.size());
            argumentTypes.add(type);
            for (String argumentType : partialArgumentTypes)
            {
                argumentTypes.add(CQLTypeParser.parse(keyspace, argumentType, types));
            }

            Function function = ColumnMask.findFunction(keyspace, functionName, argumentTypes, functions);
            if (function == null)
            {
                throw new AssertionError(format("Unable to find masking function %s(%s) for column %s.%s.%s",
                                                functionName, argumentTypes, keyspace, table, name));
            }
            else if (!(function instanceof ScalarFunction))
            {
                throw new AssertionError(format("Column %s.%s.%s is unexpectedly masked with function %s " +
                                                "which is not a scalar masking function",
                                                keyspace, table, name, function));
            }

            // Some arguments of the masking function can be null, but the CQL's list type that stores them doesn't
            // accept nulls, so we use a parallel list of booleans to store what arguments are null.
            List<Boolean> nulls = maskRow.getFrozenList("function_argument_nulls", BooleanType.instance);
            List<String> valuesAsCQL = maskRow.getFrozenList("function_argument_values", UTF8Type.instance);
            ByteBuffer[] values = new ByteBuffer[valuesAsCQL.size()];
            for (int i = 0; i < valuesAsCQL.size(); i++)
            {
                if (nulls.get(i))
                    values[i] = null;
                else
                    values[i] = argumentTypes.get(i + 1).fromString(valuesAsCQL.get(i));
            }

            mask = new ColumnMask((ScalarFunction) function, values);
        }

        return new ColumnMetadata(keyspace, table, name, type, NO_UNIQUE_ID, position, kind, mask);
    }

    private static Map<ByteBuffer, DroppedColumn> fetchDroppedColumns(String keyspace, String table, boolean isCounterTable)
    {
        String query = format("SELECT * FROM %s.%s WHERE keyspace_name = ? AND table_name = ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, DROPPED_COLUMNS);
        Map<ByteBuffer, DroppedColumn> columns = new HashMap<>();
        for (UntypedResultSet.Row row : query(query, keyspace, table))
        {
            DroppedColumn column = createDroppedColumnFromRow(row, isCounterTable);
            columns.put(column.column.name.bytes, column);
        }
        return columns;
    }

    private static DroppedColumn createDroppedColumnFromRow(UntypedResultSet.Row row, boolean isCounterTable)
    {
        String keyspace = row.getString("keyspace_name");
        String table = row.getString("table_name");
        String name = row.getString("column_name");
        /*
         * we never store actual UDT names in dropped column types (so that we can safely drop types if nothing refers to
         * them anymore), so before storing dropped columns in schema we expand UDTs to tuples. See expandUserTypes method.
         * Because of that, we can safely pass Types.none() to parse()
         */
        AbstractType<?> type = CQLTypeParser.parseDroppedType(keyspace, row.getString("type"));
        ColumnMetadata.Kind kind = row.has("kind")
                                 ? ColumnMetadata.Kind.valueOf(toUpperCaseLocalized(row.getString("kind")))
                                 : ColumnMetadata.Kind.REGULAR;
        assert kind == ColumnMetadata.Kind.REGULAR || kind == ColumnMetadata.Kind.STATIC
            : "Unexpected dropped column kind: " + kind;

        // Pass isForOfflineTool=true for dropped columns to allow historical types like non-frozen tuples
        // that were valid in older SSTable formats but are no longer allowed in current schema
        type.validateForColumn(UTF8Type.instance.decompose(name), false, isCounterTable, true, true);
        ColumnMetadata column = ColumnMetadata.droppedColumn(keyspace, table, ColumnIdentifier.getInterned(name, true), type, kind, null);
        long droppedTime = TimeUnit.MILLISECONDS.toMicros(row.getLong("dropped_time"));
        return new DroppedColumn(column, droppedTime);
    }

    private static Indexes fetchIndexes(String keyspace, String table)
    {
        String query = String.format("SELECT * FROM %s.%s WHERE keyspace_name = ? AND table_name = ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, INDEXES);
        Indexes.Builder indexes = org.apache.cassandra.schema.Indexes.builder();
        query(query, keyspace, table).forEach(row -> indexes.add(createIndexMetadataFromRow(row)));
        return indexes.build();
    }

    private static IndexMetadata createIndexMetadataFromRow(UntypedResultSet.Row row)
    {
        String name = row.getString("index_name");
        IndexMetadata.Kind type = IndexMetadata.Kind.valueOf(row.getString("kind"));
        Map<String, String> options = row.getFrozenTextMap("options");
        return IndexMetadata.fromSchemaMetadata(name, type, options);
    }

    private static Triggers fetchTriggers(String keyspace, String table)
    {
        String query = String.format("SELECT * FROM %s.%s WHERE keyspace_name = ? AND table_name = ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, TRIGGERS);
        Triggers.Builder triggers = org.apache.cassandra.schema.Triggers.builder();
        query(query, keyspace, table).forEach(row -> triggers.add(createTriggerFromRow(row)));
        return triggers.build();
    }

    private static TriggerMetadata createTriggerFromRow(UntypedResultSet.Row row)
    {
        String name = row.getString("trigger_name");
        String classOption = row.getFrozenTextMap("options").get("class");
        return new TriggerMetadata(name, classOption);
    }

    private static Views fetchViews(String keyspaceName, Types types, UserFunctions functions)
    {
        String query = format("SELECT view_name FROM %s.%s WHERE keyspace_name = ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, VIEWS);

        Views.Builder views = org.apache.cassandra.schema.Views.builder();
        for (UntypedResultSet.Row row : query(query, keyspaceName))
            views.put(fetchView(keyspaceName, row.getString("view_name"), types, functions));
        return views.build();
    }

    /**
     * The materialized views in the format of DSE 6.7 and later in the schema tables. This release doesn't load their
     * hidden columns.
     */
    public static List<String> viewsInDseFormat()
    {
        List<String> views = new ArrayList<>();
        for (UntypedResultSet.Row row : query(String.format("SELECT * FROM %s.%s", SchemaConstants.SCHEMA_KEYSPACE_NAME, VIEWS)))
        {
            if (isInDseFormat(row))
                views.add(row.getString("keyspace_name") + '.' + row.getString("view_name"));
        }
        return views;
    }

    // the schema tables of the Apache Cassandra modes don't have the version column
    private static boolean isInDseFormat(UntypedResultSet.Row view)
    {
        return view.has("version") && view.getInt("version") != 0;
    }

    private static ViewMetadata fetchView(String keyspaceName, String viewName, Types types, UserFunctions functions)
    {
        String query = String.format("SELECT * FROM %s.%s WHERE keyspace_name = ? AND view_name = ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, VIEWS);
        UntypedResultSet rows = query(query, keyspaceName, viewName);
        if (rows.isEmpty())
            throw new RuntimeException(String.format("%s:%s not found in the schema definitions keyspace.", keyspaceName, viewName));
        UntypedResultSet.Row row = rows.one();
        // the start in a DSE mode refuses every view, and the tools only need the tables' files
        if (isInDseFormat(row) && !DseCompat.enabled() && !DatabaseDescriptor.isClientOrToolInitialized())
            throw new ConfigurationException(format("Materialized view %s.%s is in the format of DSE 6.7 and later, which " +
                                                    "this release doesn't support", keyspaceName, viewName));

        TableId baseTableId = TableId.fromUUID(row.getUUID("base_table_id"));
        String baseTableName = row.getString("base_table_name");
        boolean includeAll = row.getBoolean("include_all_columns");
        String whereClauseString = row.getString("where_clause");

        List<ColumnMetadata> columns = fetchColumns(keyspaceName, viewName, types, functions, false);

        TableMetadata metadata =
            TableMetadata.builder(keyspaceName, viewName, TableId.fromUUID(row.getUUID("id")))
                         .kind(TableMetadata.Kind.VIEW)
                         .addColumns(columns)
                         .droppedColumns(fetchDroppedColumns(keyspaceName, viewName, false))
                         .params(createTableParamsFromRow(row, keyspaceName, viewName))
                         .build();

        WhereClause whereClause;

        try
        {
            whereClause = WhereClause.parse(whereClauseString);
        }
        catch (RecognitionException e)
        {
            throw new RuntimeException(format("Unexpected error while parsing materialized view's where clause for '%s' (got %s)", viewName, whereClauseString));
        }

        return new ViewMetadata(baseTableId, baseTableName, includeAll, whereClause, metadata);
    }

    private static UserFunctions fetchFunctions(String keyspaceName, Types types)
    {
        Collection<UDFunction> udfs = fetchUDFs(keyspaceName, types);
        Collection<UDAggregate> udas = fetchUDAs(keyspaceName, udfs, types);

        return UserFunctions.builder().add(udfs).add(udas).build();
    }

    private static Collection<UDFunction> fetchUDFs(String keyspaceName, Types types)
    {
        String query = format("SELECT * FROM %s.%s WHERE keyspace_name = ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, FUNCTIONS);

        Collection<UDFunction> functions = new ArrayList<>();
        for (UntypedResultSet.Row row : query(query, keyspaceName))
            functions.add(createUDFFromRow(row, types));
        return functions;
    }

    private static UDFunction createUDFFromRow(UntypedResultSet.Row row, Types types)
    {
        String ksName = row.getString("keyspace_name");
        String functionName = row.getString("function_name");
        FunctionName name = new FunctionName(ksName, functionName);

        List<ColumnIdentifier> argNames = new ArrayList<>();
        for (String arg : row.getFrozenList("argument_names", UTF8Type.instance))
            argNames.add(new ColumnIdentifier(arg, true));

        List<AbstractType<?>> argTypes = new ArrayList<>();
        for (String type : row.getFrozenList("argument_types", UTF8Type.instance))
            argTypes.add(CQLTypeParser.parse(ksName, type, types).udfType());

        AbstractType<?> returnType = CQLTypeParser.parse(ksName, row.getString("return_type"), types).udfType();

        String language = row.getString("language");
        String body = row.getString("body");
        boolean calledOnNullInput = row.getBoolean("called_on_null_input");
        boolean deterministic = row.has("deterministic") && row.getBoolean("deterministic");
        boolean monotonic = row.has("monotonic") && row.getBoolean("monotonic");

        List<ColumnIdentifier> monotonicOn = row.has("monotonic_on")
                                             ? row.getFrozenList("monotonic_on", UTF8Type.instance)
                                                  .stream()
                                                  .map(arg -> new ColumnIdentifier(arg, true))
                                                  .collect(toList())
                                             : Collections.emptyList();

        /*
         * TODO: find a way to get rid of Schema.instance dependency; evaluate if the opimisation below makes a difference
         * in the first place. Remove if it isn't.
         */
        UserFunction existing = Schema.instance.findUserFunction(name, argTypes).orElse(null);
        if (existing instanceof UDFunction)
        {
            // This check prevents duplicate compilation of effectively the same UDF.
            // Duplicate compilation attempts can occur on the coordinator node handling the CREATE FUNCTION
            // statement, since CreateFunctionStatement needs to execute UDFunction.create but schema migration
            // also needs that (since it needs to handle its own change).
            UDFunction udf = (UDFunction) existing;
            if (udf.argNames().equals(argNames) &&
                udf.argTypes().equals(argTypes) &&
                udf.returnType().equals(returnType) &&
                !udf.isAggregate() &&
                udf.language().equals(language) &&
                udf.body().equals(body) &&
                udf.isCalledOnNullInput() == calledOnNullInput &&
                udf.isDeterministic() == deterministic &&
                udf.isMonotonic() == monotonic &&
                udf.monotonicOn().equals(monotonicOn))
            {
                logger.trace("Skipping duplicate compilation of already existing UDF {}", name);
                return udf;
            }
        }

        try
        {
            return UDFunction.create(name, argNames, argTypes, returnType, calledOnNullInput, language, body, deterministic, monotonic, monotonicOn);
        }
        catch (InvalidRequestException e)
        {
            logger.error(String.format("Cannot load function '%s' from schema: this function won't be available (on this node)", name), e);
            return UDFunction.createBrokenFunction(name, argNames, argTypes, returnType, calledOnNullInput, language, body, deterministic, monotonic, monotonicOn, e);
        }
    }

    private static Collection<UDAggregate> fetchUDAs(String keyspaceName, Collection<UDFunction> udfs, Types types)
    {
        String query = format("SELECT * FROM %s.%s WHERE keyspace_name = ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, AGGREGATES);

        Collection<UDAggregate> aggregates = new ArrayList<>();
        query(query, keyspaceName).forEach(row -> aggregates.add(createUDAFromRow(row, udfs, types)));
        return aggregates;
    }

    private static UDAggregate createUDAFromRow(UntypedResultSet.Row row, Collection<UDFunction> functions, Types types)
    {
        String ksName = row.getString("keyspace_name");
        String functionName = row.getString("aggregate_name");
        FunctionName name = new FunctionName(ksName, functionName);

        List<AbstractType<?>> argTypes =
            row.getFrozenList("argument_types", UTF8Type.instance)
               .stream()
               .map(t -> CQLTypeParser.parse(ksName, t, types).udfType())
               .collect(toList());

        AbstractType<?> returnType = CQLTypeParser.parse(ksName, row.getString("return_type"), types).udfType();

        FunctionName stateFunc = new FunctionName(ksName, (row.getString("state_func")));

        FunctionName finalFunc = row.has("final_func") ? new FunctionName(ksName, row.getString("final_func")) : null;
        AbstractType<?> stateType = row.has("state_type") ? CQLTypeParser.parse(ksName, row.getString("state_type"), types) : null;
        ByteBuffer initcond;
        if (row.has("initcond"))
        {
            String term = row.getString("initcond");
            initcond = Term.asBytes(ksName, term, stateType);
        }
        else
        {
            initcond = null;
        }
        boolean deterministic = row.has("deterministic") && row.getBoolean("deterministic");

        return UDAggregate.create(functions, name, argTypes, returnType, stateFunc, finalFunc, stateType, initcond, deterministic);
    }

    private static UntypedResultSet query(String query, Object... variables)
    {
        MergedRows rows = mergedRows.get();
        return rows == null ? executeInternal(query, variables) : rows.query(query, variables);
    }

    /**
     * The rows of the schema tables with mutations merged in memory, read by the queries that read the tables.
     */
    private static final class MergedRows
    {
        private final Map<DecoratedKey, List<Mutation>> mutations = new HashMap<>();
        private final boolean replace;
        private final Map<Pair<TableId, DecoratedKey>, PartitionUpdate> partitions = new HashMap<>();

        private MergedRows(Collection<Mutation> mutations, boolean replace)
        {
            for (Mutation mutation : mutations)
                this.mutations.computeIfAbsent(mutation.key(), k -> new ArrayList<>()).add(mutation);
            this.replace = replace;
        }

        private UntypedResultSet query(String query, Object... variables)
        {
            SelectStatement select = (SelectStatement) QueryProcessor.prepareInternal(query).statement;
            long nowInSec = FBUtilities.nowInSeconds();
            ReadQuery read = select.getQuery(QueryProcessor.makeInternalOptions(select, variables), nowInSec);
            List<PartitionIterator> results = new ArrayList<>();
            for (SinglePartitionReadCommand command : ((SinglePartitionReadCommand.Group) read).queries)
            {
                assert command.rowFilter().isEmpty() : query;
                PartitionUpdate partition = partitions.computeIfAbsent(Pair.create(command.metadata().id, command.partitionKey()),
                                                                       k -> merge(command.metadata(), command.partitionKey(), nowInSec));
                UnfilteredRowIterator rows = command.clusteringIndexFilter().getUnfilteredRowIterator(command.columnFilter(), partition);
                results.add(PartitionIterators.singletonIterator(UnfilteredRowIterators.filter(rows, nowInSec)));
            }
            return UntypedResultSet.create(select.process(PartitionIterators.concat(results), nowInSec, true, ClientState.forInternalCalls()));
        }

        private PartitionUpdate merge(TableMetadata table, DecoratedKey key, long nowInSec)
        {
            List<PartitionUpdate> updates = new ArrayList<>();
            if (!replace)
                updates.add(current(table, key, nowInSec));
            for (Mutation mutation : mutations.getOrDefault(key, Collections.emptyList()))
            {
                PartitionUpdate update = mutation.getPartitionUpdate(table);
                if (update != null)
                    updates.add(update);
            }
            return updates.isEmpty() ? PartitionUpdate.emptyUpdate(table, key) : PartitionUpdate.merge(updates);
        }

        private static PartitionUpdate current(TableMetadata table, DecoratedKey key, long nowInSec)
        {
            SinglePartitionReadCommand command = SinglePartitionReadCommand.fullPartitionRead(table, nowInSec, key);
            try (ReadExecutionController executionController = command.executionController();
                 UnfilteredRowIterator partition = command.queryMemtableAndDisk(getSchemaCFS(table.name), executionController))
            {
                return PartitionUpdate.fromIterator(partition, command.columnFilter());
            }
        }
    }

    /*
     * Merging schema
     */

    /**
     * Computes the set of names of keyspaces affected by the provided schema mutations.
     */
    public static Set<String> affectedKeyspaces(Collection<Mutation> mutations)
    {
        // only compare the keyspaces affected by this set of schema mutations
        return mutations.stream()
                        .map(m -> UTF8Type.instance.compose(m.key().getKey()))
                        .collect(toSet());
    }

    public static void applyChanges(Collection<Mutation> mutations)
    {
        mutations.forEach(Mutation::apply);
        SchemaKeyspace.flush();
    }

    /**
     * Fetches the given keyspaces as they would be after writing {@code mutations}, from the current rows of the schema
     * tables merged in memory with the mutations, or from the mutations alone if {@code replace}, without writing them.
     */
    public static Keyspaces fetchKeyspaces(Set<String> toFetch, Collection<Mutation> mutations, boolean replace)
    {
        if (toFetch.isEmpty())
            return org.apache.cassandra.schema.Keyspaces.none();

        mergedRows.set(new MergedRows(mutations, replace));
        try
        {
            return fetchKeyspaces(toFetch);
        }
        finally
        {
            mergedRows.remove();
        }
    }

    static Keyspaces fetchKeyspaces(Set<String> toFetch)
    {
        /*
         * We know the keyspace names we are going to query, but we still want to run the SELECT IN
         * query, to filter out the keyspaces that had been dropped by the applied mutation set.
         */
        String query = format("SELECT keyspace_name FROM %s.%s WHERE keyspace_name IN ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, KEYSPACES);

        Keyspaces keyspaces = org.apache.cassandra.schema.Keyspaces.NONE;
        for (UntypedResultSet.Row row : query(query, new ArrayList<>(toFetch)))
            keyspaces = keyspaces.with(fetchKeyspace(row.getString("keyspace_name")));
        return keyspaces;
    }

    @VisibleForTesting
    static class MissingColumns extends RuntimeException
    {
        MissingColumns(String message)
        {
            super(message);
        }
    }

    private static ReadRepairStrategy getReadRepairStrategy(UntypedResultSet.Row row)
    {
        return row.has("read_repair")
               ? ReadRepairStrategy.fromString(row.getString("read_repair"))
               : ReadRepairStrategy.BLOCKING;
    }

    private static FastPathStrategy getFastPathStrategy(UntypedResultSet.Row row)
    {
        return row.has("fast_path")
               ? FastPathStrategy.fromMap(row.getFrozenTextMap("fast_path"))
               : FastPathStrategy.inheritKeyspace();
    }
}
