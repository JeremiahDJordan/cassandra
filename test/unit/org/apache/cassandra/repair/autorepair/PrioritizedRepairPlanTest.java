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

package org.apache.cassandra.repair.autorepair;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.CqlBuilder;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.schema.AlterTableStatement;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.cql3.statements.schema.CreateViewStatement;
import org.apache.cassandra.schema.AutoRepairParams;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableParams;
import org.apache.cassandra.service.AutoRepairService;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Unit tests for {@link org.apache.cassandra.repair.autorepair.PrioritizedRepairPlan}
 */
public class PrioritizedRepairPlanTest extends CQLTester
{
    private static StorageCompatibilityMode originalMode;

    @BeforeClass
    public static void setup()
    {
        // system_schema.tables has no auto_repair column with storage_compatibility_mode HCD_2, the test default
        originalMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        StorageService.instance.doAutoRepairSetup();
    }

    @AfterClass
    public static void restoreStorageCompatibilityMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(originalMode);
    }

    @Test
    public void testBuildWithDifferentPriorities()
    {
        // Test reordering assignments with different priorities
        String table1 = createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT) WITH auto_repair = {'full_enabled': 'true', 'priority': '2'}");
        String table2 = createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT) WITH auto_repair = {'full_enabled': 'true', 'priority': '3'}");
        String table3 = createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT) WITH auto_repair = {'full_enabled': 'true', 'priority': '1'}");

        List<PrioritizedRepairPlan> prioritizedRepairPlans = PrioritizedRepairPlan.build(new HashMap<>(){{put(KEYSPACE, Arrays.asList(table1, table2, table3));}}, AutoRepairConfig.RepairType.FULL, (l) -> {},
                                                                       AutoRepairService.instance.getAutoRepairConfig().getRepairPrimaryTokenRangeOnly(AutoRepairConfig.RepairType.FULL));
        assertEquals(3, prioritizedRepairPlans.size());

        // Verify the order is by descending priority and matches the expected tables
        assertEquals(3, prioritizedRepairPlans.get(0).getPriority());
        assertEquals(table2, prioritizedRepairPlans.get(0).getKeyspaceRepairPlans().get(0).getTableNames().get(0));

        assertEquals(2, prioritizedRepairPlans.get(1).getPriority());
        assertEquals(table1, prioritizedRepairPlans.get(1).getKeyspaceRepairPlans().get(0).getTableNames().get(0));

        assertEquals(1, prioritizedRepairPlans.get(2).getPriority());
        assertEquals(table3, prioritizedRepairPlans.get(2).getKeyspaceRepairPlans().get(0).getTableNames().get(0));
    }

    @Test
    public void testBuildWithSamePriority()
    {
        // Test reordering assignments with the same priority
        String table1 = createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT) WITH auto_repair = {'full_enabled': 'true', 'priority': '2'}");
        String table2 = createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT) WITH auto_repair = {'full_enabled': 'true', 'priority': '2'}");
        String table3 = createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT) WITH auto_repair = {'full_enabled': 'true', 'priority': '2'}");

        // Expect only 1 plan since all tables share the same priority
        List<PrioritizedRepairPlan> prioritizedRepairPlans = PrioritizedRepairPlan.build(new HashMap<>(){{put(KEYSPACE, Arrays.asList(table1, table2, table3));}}, AutoRepairConfig.RepairType.FULL, (l) -> {},
                                                                                         AutoRepairService.instance.getAutoRepairConfig().getRepairPrimaryTokenRangeOnly(AutoRepairConfig.RepairType.FULL));
        assertEquals(1, prioritizedRepairPlans.size());

        // Verify all tables present in the plan
        assertEquals(1, prioritizedRepairPlans.get(0).getKeyspaceRepairPlans().size());
        KeyspaceRepairPlan keyspaceRepairPlan = prioritizedRepairPlans.get(0).getKeyspaceRepairPlans().get(0);

        List<String> tableNames = keyspaceRepairPlan.getTableNames();
        assertEquals(3, tableNames.size());
        assertEquals(table1, tableNames.get(0));
        assertEquals(table2, tableNames.get(1));
        assertEquals(table3, tableNames.get(2));
    }

    @Test
    public void testBuildWithMixedPriorities()
    {
        String ks1 = createKeyspace("CREATE KEYSPACE %s WITH replication={ 'class' : 'SimpleStrategy', 'replication_factor' : 1 }");
        String table1 = createTable(ks1, "CREATE TABLE %s (k INT PRIMARY KEY, v INT) WITH auto_repair = {'full_enabled': 'true', 'priority': '2'}");
        String table2 = createTable(ks1, "CREATE TABLE %s (k INT PRIMARY KEY, v INT) WITH auto_repair = {'full_enabled': 'true', 'priority': '3'}");
        String table3 = createTable(ks1, "CREATE TABLE %s (k INT PRIMARY KEY, v INT) WITH auto_repair = {'full_enabled': 'true', 'priority': '2'}");
        String table4 = createTable(ks1, "CREATE TABLE %s (k INT PRIMARY KEY, v INT) WITH auto_repair = {'full_enabled': 'true', 'priority': '1'}");
        // No priority table should be bucketed at priority 0
        String table5 = createTable(ks1,"CREATE TABLE %s (k INT PRIMARY KEY, v INT)");

        // Create a new keyspace to ensure its tables get grouped with appropriate priority bucket
        String ks2 = createKeyspace("CREATE KEYSPACE %s WITH replication={ 'class' : 'SimpleStrategy', 'replication_factor' : 1 }");
        String table6 = createTable(ks2,"CREATE TABLE %s (k INT PRIMARY KEY, v INT)");
        String table7 = createTable(ks2,"CREATE TABLE %s (k INT PRIMARY KEY, v INT) WITH auto_repair = {'full_enabled': 'true', 'priority': '1'}");

        Map<String, List<String>> keyspaceToTableMap = new HashMap<>();
        keyspaceToTableMap.put(ks1, Lists.newArrayList(table1, table2, table3, table4, table5));
        keyspaceToTableMap.put(ks2, Lists.newArrayList(table6, table7));

        // Expect 4 plans
        List<PrioritizedRepairPlan> prioritizedRepairPlans = PrioritizedRepairPlan.build(keyspaceToTableMap, AutoRepairConfig.RepairType.FULL, java.util.Collections::sort, true);
        assertEquals(4, prioritizedRepairPlans.size());

        // Verify the order is by descending priority and matches the expected tables
        assertEquals(3, prioritizedRepairPlans.get(0).getPriority());
        assertEquals(1, prioritizedRepairPlans.get(0).getKeyspaceRepairPlans().size());
        assertEquals(ks1, prioritizedRepairPlans.get(0).getKeyspaceRepairPlans().get(0).getKeyspaceName());
        assertEquals(table2, prioritizedRepairPlans.get(0).getKeyspaceRepairPlans().get(0).getTableNames().get(0));

        assertEquals(2, prioritizedRepairPlans.get(1).getPriority());
        assertEquals(1, prioritizedRepairPlans.get(1).getKeyspaceRepairPlans().size());

        assertEquals(ks1, prioritizedRepairPlans.get(1).getKeyspaceRepairPlans().get(0).getKeyspaceName());
        assertEquals(table1, prioritizedRepairPlans.get(1).getKeyspaceRepairPlans().get(0).getTableNames().get(0));
        assertEquals(table3, prioritizedRepairPlans.get(1).getKeyspaceRepairPlans().get(0).getTableNames().get(1));

        assertEquals(1, prioritizedRepairPlans.get(2).getPriority());
        // 2 keyspaces should be present at priority 1
        assertEquals(2, prioritizedRepairPlans.get(2).getKeyspaceRepairPlans().size());
        // ks1.table4 expected in first plan
        assertEquals(ks1, prioritizedRepairPlans.get(2).getKeyspaceRepairPlans().get(0).getKeyspaceName());
        assertEquals(table4, prioritizedRepairPlans.get(2).getKeyspaceRepairPlans().get(0).getTableNames().get(0));
        // ks2.table7 expected in second plan
        assertEquals(ks2, prioritizedRepairPlans.get(2).getKeyspaceRepairPlans().get(1).getKeyspaceName());
        assertEquals(table7, prioritizedRepairPlans.get(2).getKeyspaceRepairPlans().get(1).getTableNames().get(0));

        // Tables without priority should get bucketed at priority 0
        assertEquals(0, prioritizedRepairPlans.get(3).getPriority());
        // 2 keyspaces expected
        assertEquals(2, prioritizedRepairPlans.get(3).getKeyspaceRepairPlans().size());
        // ks1.table5 expected in first plan
        assertEquals(ks1, prioritizedRepairPlans.get(3).getKeyspaceRepairPlans().get(0).getKeyspaceName());
        assertEquals(table5, prioritizedRepairPlans.get(3).getKeyspaceRepairPlans().get(0).getTableNames().get(0));
        // ks2.table6 expected in second plan
        assertEquals(ks2, prioritizedRepairPlans.get(3).getKeyspaceRepairPlans().get(1).getKeyspaceName());
        assertEquals(table6, prioritizedRepairPlans.get(3).getKeyspaceRepairPlans().get(1).getTableNames().get(0));
    }

    @Test
    public void testBuildWithEmptyTableList()
    {
        // Test with an empty table list (should remain empty)
        List<PrioritizedRepairPlan> prioritizedRepairPlans = PrioritizedRepairPlan.build(new HashMap<>(){{put(KEYSPACE, Arrays.asList());}}, AutoRepairConfig.RepairType.FULL, (l) -> {},
                                                                                         AutoRepairService.instance.getAutoRepairConfig().getRepairPrimaryTokenRangeOnly(AutoRepairConfig.RepairType.FULL));
        assertTrue(prioritizedRepairPlans.isEmpty());
    }

    @Test
    public void testBuildWithOneTable()
    {
        // Test with a single element (should remain unchanged)
        String table1 = createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT) WITH auto_repair = {'full_enabled': 'true', 'priority': '5'}");

        // Expect only 1 plans
        List<PrioritizedRepairPlan> prioritizedRepairPlans = PrioritizedRepairPlan.build(new HashMap<>(){{put(KEYSPACE, Arrays.asList(table1));}}, AutoRepairConfig.RepairType.FULL, (l) -> {},
                                                                                         AutoRepairService.instance.getAutoRepairConfig().getRepairPrimaryTokenRangeOnly(AutoRepairConfig.RepairType.FULL));
        assertEquals(1, prioritizedRepairPlans.size());

        // Verify the order is by descending priority and matches the expected tables
        assertEquals(5, prioritizedRepairPlans.get(0).getPriority());
        assertEquals(table1, prioritizedRepairPlans.get(0).getKeyspaceRepairPlans().get(0).getTableNames().get(0));
    }

    @Test
    public void testBuildSkipsTableWithInvalidPriority()
    {
        String table1 = createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT) WITH auto_repair = {'full_enabled': 'true', 'priority': '2'}");
        String table2 = createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT)");

        // a stored priority that CREATE and ALTER reject
        TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, table2);
        TableParams params = metadata.params.unbuild().automatedRepair(AutoRepairParams.create(ImmutableMap.of("priority", "2147483648"))).build();
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(KEYSPACE);
        SchemaTestUtil.addOrUpdateKeyspace(keyspace.withSwapped(keyspace.tables.withSwapped(metadata.unbuild().params(params).build())), true);

        List<PrioritizedRepairPlan> prioritizedRepairPlans = PrioritizedRepairPlan.build(new HashMap<String, List<String>>(){{put(KEYSPACE, Arrays.asList(table1, table2));}}, AutoRepairConfig.RepairType.FULL, (l) -> {},
                                                                                         AutoRepairService.instance.getAutoRepairConfig().getRepairPrimaryTokenRangeOnly(AutoRepairConfig.RepairType.FULL));
        assertEquals(1, prioritizedRepairPlans.size());
        assertEquals(2, prioritizedRepairPlans.get(0).getPriority());
        assertEquals(Arrays.asList(table1), prioritizedRepairPlans.get(0).getKeyspaceRepairPlans().get(0).getTableNames());
    }

    @Test
    public void testAutoRepairOptionRejectedInPre50CompatibilityMode() throws Throwable
    {
        createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT)");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        try
        {
            assertInvalidMessage("auto_repair option is not supported while storage_compatibility_mode is HCD_1",
                                 "ALTER TABLE %s WITH auto_repair = {'full_enabled': 'false'}");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        }
    }

    @Test
    public void testAutoRepairOptionRejectedInHcd2CompatibilityMode() throws Throwable
    {
        createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT)");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_2);
        try
        {
            assertInvalidMessage("auto_repair option is not supported while storage_compatibility_mode is HCD_2",
                                 "ALTER TABLE %s WITH auto_repair = {'full_enabled': 'false'}");
            assertInvalidMessage("auto_repair option is not supported while storage_compatibility_mode is HCD_2",
                                 "CREATE MATERIALIZED VIEW " + KEYSPACE + ".mv_rejected AS SELECT * FROM %s " +
                                 "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k) WITH auto_repair = {'full_enabled': 'false'}");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        }
    }

    @Test
    public void testAutoRepairOptionRejectedInCassandra5CompatibilityMode() throws Throwable
    {
        createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT)");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_5);
        try
        {
            assertInvalidMessage("auto_repair option is not supported while storage_compatibility_mode is CASSANDRA_5",
                                 "CREATE TABLE " + KEYSPACE + ".t_rejected (k INT PRIMARY KEY) WITH auto_repair = {'full_enabled': 'false'}");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        }
    }

    @Test
    public void testAutoRepairOptionReplayedInHcd2CompatibilityMode()
    {
        String table = createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT)");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_2);
        try
        {
            // nodes replaying committed statements from the metadata log apply them without the submission checks
            AlterTableStatement alter = (AlterTableStatement) QueryProcessor.parseStatement(formatQuery("ALTER TABLE %s WITH auto_repair = {'priority': '7'}"))
                                                                            .prepare(ClientState.forInternalCalls());
            TableMetadata altered = alter.apply(ClusterMetadata.current()).getNullable(KEYSPACE).getTableOrViewNullable(table);
            assertEquals(7, altered.params.autoRepair.priority());

            CreateTableStatement create = (CreateTableStatement) QueryProcessor.parseStatement("CREATE TABLE " + KEYSPACE + ".t_replayed (k INT PRIMARY KEY) WITH auto_repair = {'priority': '8'}")
                                                                               .prepare(ClientState.forInternalCalls());
            TableMetadata created = create.apply(ClusterMetadata.current()).getNullable(KEYSPACE).getTableOrViewNullable("t_replayed");
            assertEquals(8, created.params.autoRepair.priority());

            CreateViewStatement view = (CreateViewStatement) QueryProcessor.parseStatement(formatQuery("CREATE MATERIALIZED VIEW " + KEYSPACE + ".mv_replayed AS SELECT * FROM %s " +
                                                                                                       "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k) WITH auto_repair = {'priority': '9'}"))
                                                                           .prepare(ClientState.forInternalCalls());
            TableMetadata createdView = view.apply(ClusterMetadata.current()).getNullable(KEYSPACE).getTableOrViewNullable("mv_replayed");
            assertEquals(9, createdView.params.autoRepair.priority());
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        }
    }

    /** The statement is logged with the memtable in its string form, and replayed with its other options. */
    @Test
    public void testAutoRepairOptionReplayedForViewWithMemtableMap()
    {
        createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT)");
        AutoRepairConfig config = DatabaseDescriptor.getAutoRepairConfig();
        boolean schedulingEnabled = config.isAutoRepairSchedulingEnabled();
        config.setAutoRepairSchedulingEnabled(false);
        try
        {
            CreateViewStatement view = (CreateViewStatement) QueryProcessor.parseStatement(formatQuery("CREATE MATERIALIZED VIEW " + KEYSPACE + ".mv_logged AS SELECT * FROM %s " +
                                                                                                       "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k) " +
                                                                                                       "WITH memtable = {'class': 'SkipListMemtable'} AND auto_repair = {'priority': '9'}"))
                                                                           .prepare(ClientState.forInternalCalls());
            view.apply(ClusterMetadata.current());
            CreateViewStatement replayed = (CreateViewStatement) QueryProcessor.parseStatement(view.cql()).prepare(ClientState.forInternalCalls());
            TableMetadata createdView = replayed.apply(ClusterMetadata.current()).getNullable(KEYSPACE).getTableOrViewNullable("mv_logged");
            assertEquals(9, createdView.params.autoRepair.priority());
            assertEquals("skiplist", createdView.params.memtable.configurationKey());
        }
        finally
        {
            config.setAutoRepairSchedulingEnabled(schedulingEnabled);
        }
    }

    @Test
    public void testAutoRepairOptionInCqlOnlyIn50CompatibilityMode()
    {
        createTable("CREATE TABLE %s (k INT PRIMARY KEY, v INT)");
        TableParams params = getCurrentColumnFamilyStore().metadata().params;
        AutoRepairConfig config = DatabaseDescriptor.getAutoRepairConfig();
        boolean schedulingEnabled = config.isAutoRepairSchedulingEnabled();
        config.setAutoRepairSchedulingEnabled(true);
        try
        {
            assertTrue(cqlOf(params).contains("auto_repair"));
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
            assertFalse(cqlOf(params).contains("auto_repair"));
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_2);
            assertFalse(cqlOf(params).contains("auto_repair"));
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_5);
            assertFalse(cqlOf(params).contains("auto_repair"));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            config.setAutoRepairSchedulingEnabled(schedulingEnabled);
        }
    }

    private static String cqlOf(TableParams params)
    {
        CqlBuilder builder = new CqlBuilder();
        params.appendCqlTo(builder, false);
        return builder.toString();
    }
}
