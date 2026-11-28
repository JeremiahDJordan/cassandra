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

package org.apache.cassandra.distributed.test.repair;

import java.io.IOException;

import com.google.common.collect.ImmutableMap;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertTrue;

/**
 * The keys of a table's auto_repair map are in lower case in the schema tables. The schema tables of the modes before
 * 6.0 store auto_repair only with {@code -Dcassandra.autorepair.enable=true}, as in DataStax 5.0.
 */
public class AutoRepairTablePropertyTest extends TestBaseImpl
{
    private static WithProperties properties;
    private static Cluster cluster;

    @BeforeClass
    public static void init() throws IOException
    {
        properties = new WithProperties().set(CassandraRelevantProperties.AUTOREPAIR_ENABLE, true);
        cluster = init(Cluster.build(1).start());
        cluster.get(1).runOnInstance(() -> DatabaseDescriptor.getAutoRepairConfig().setAutoRepairSchedulingEnabled(true));
    }

    @AfterClass
    public static void teardown()
    {
        try
        {
            if (cluster != null)
                cluster.close();
        }
        finally
        {
            properties.close();
        }
    }

    @Test
    public void testAutoRepairKeysStoredInLowerCase()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.upper_case_keys (k int PRIMARY KEY) WITH auto_repair = {'FULL_ENABLED': 'false', 'Priority': '7'}"));

        assertRows(cluster.coordinator(1).execute("SELECT auto_repair FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?",
                                                  ConsistencyLevel.ONE, KEYSPACE, "upper_case_keys"),
                   row(ImmutableMap.of("full_enabled", "false",
                                       "incremental_enabled", "true",
                                       "preview_repaired_enabled", "true",
                                       "priority", "7")));

        Object[][] describe = cluster.coordinator(1).execute(withKeyspace("DESCRIBE TABLE %s.upper_case_keys"), ConsistencyLevel.ONE);
        assertTrue((String) describe[0][3], ((String) describe[0][3]).contains("auto_repair = {'full_enabled': 'false', 'incremental_enabled': 'true', 'preview_repaired_enabled': 'true', 'priority': '7'}"));
    }
}
