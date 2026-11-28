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

package org.apache.cassandra.distributed.upgrade;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node in storage_compatibility_mode CASSANDRA_4 and an Apache Cassandra 4.0 node agree on the schema version at
 * startup and after schema changes made through either node, and write the schema alike.
 */
public class Cassandra4ModeSchemaTest extends ApacheMixedClusterTestBase
{
    private static final String STATE_FUNCTION = "CREATE FUNCTION %s.%s (s frozen<tuple<int, int>>, v int) RETURNS NULL ON NULL INPUT " +
                                                 "RETURNS frozen<tuple<int, int>> LANGUAGE java " +
                                                 "AS 'return udfContext.newReturnTupleValue().setInt(0, s.getInt(0) + v).setInt(1, s.getInt(1) + 1);'";
    private static final String AGGREGATE = "CREATE AGGREGATE %s.%s (int) SFUNC %s STYPE frozen<tuple<int, int>> INITCOND (0, 0)";

    @Test
    public void testSchemaVersionAgreement() throws Throwable
    {
        Version apache = apacheVersion();
        try (UpgradeableCluster cluster = startCluster(2,
                                                       config -> {
                                                           config.set("enable_user_defined_functions", true)
                                                                 .set("enable_materialized_views", true);
                                                           if (config.num() == 1)
                                                               config.set("storage_compatibility_mode", "CASSANDRA_4");
                                                       },
                                                       CURRENT_VERSION, apache))
        {
            assertSchemaAgreement(cluster);
            for (int node = 1; node <= cluster.size(); node++)
                assertRows(cluster.get(node).executeInternal("SELECT writetime(durable_writes) FROM system_schema.keyspaces WHERE keyspace_name = 'system_auth'"),
                           row(0L));

            execute(cluster, 1, "CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            execute(cluster, 2, "CREATE TYPE %s.udt (a int, b frozen<tuple<int, text>>)");
            execute(cluster, 1, "CREATE TABLE %s.tbl (pk int, ck int, s int static, t frozen<tuple<int, int>>, m map<text, frozen<list<int>>>, " +
                                "u frozen<udt>, v int, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC) AND comment = 'c'");
            execute(cluster, 2, "ALTER TABLE %s.tbl DROP m");
            execute(cluster, 1, "CREATE INDEX ON %s.tbl (v)");
            execute(cluster, 2, "CREATE MATERIALIZED VIEW %1$s.mv AS SELECT pk, ck, v FROM %1$s.tbl " +
                                "WHERE pk IS NOT NULL AND ck IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, pk, ck)");
            execute(cluster, 1, String.format(STATE_FUNCTION, "%s", "state1"));
            execute(cluster, 2, String.format(STATE_FUNCTION, "%s", "state2"));
            execute(cluster, 1, String.format(AGGREGATE, "%s", "agg1", "state1"));
            execute(cluster, 2, String.format(AGGREGATE, "%s", "agg2", "state2"));

            for (int node = 1; node <= cluster.size(); node++)
            {
                assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT return_type FROM system_schema.functions WHERE keyspace_name = '%s'")),
                           row("frozen<tuple<int, int>>"), row("frozen<tuple<int, int>>"));
                assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT state_type, return_type FROM system_schema.aggregates WHERE keyspace_name = '%s'")),
                           row("frozen<tuple<int, int>>", "frozen<tuple<int, int>>"), row("frozen<tuple<int, int>>", "frozen<tuple<int, int>>"));
            }
            assertThat((String) cluster.get(1).executeInternal(withKeyspace("DESCRIBE TABLE %s.tbl"))[0][3]).doesNotContain("AND memtable = ");
        }
    }

    private static void execute(UpgradeableCluster cluster, int node, String query)
    {
        cluster.coordinator(node).execute(withKeyspace(query), ALL);
        assertSchemaAgreement(cluster);
    }
}
