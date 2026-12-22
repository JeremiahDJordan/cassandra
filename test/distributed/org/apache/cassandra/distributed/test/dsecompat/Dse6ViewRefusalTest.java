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

package org.apache.cassandra.distributed.test.dsecompat;

import java.util.List;
import java.util.concurrent.ExecutionException;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The in-place upgrade from DSE does not support materialized views: a node whose schema holds one refuses to start in
 * the DSE 6 compatibility mode, before it opens the sstables of the view.
 */
@Category(SlowDseUpgradeTests.class)
public class Dse6ViewRefusalTest extends DseDialectTestBase
{
    @Test
    public void aNodeWithAMaterializedViewDoesNotStartInDse6Mode() throws Throwable
    {
        try (WithProperties properties = harnessProperties();
             // stands for the DSE node that created the view
             UpgradeableCluster cluster = hcd12Cluster(1, c -> c.set("enable_materialized_views", true)
                                                                 .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false)))
        {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".t (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
            cluster.schemaChange("CREATE MATERIALIZED VIEW " + KEYSPACE + ".t_by_v AS SELECT pk, ck, v FROM " +
                                 KEYSPACE + ".t WHERE v IS NOT NULL AND pk IS NOT NULL AND ck IS NOT NULL " +
                                 "PRIMARY KEY (v, pk, ck)");
            cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".t (pk, ck, v) VALUES (1, 1, 'a')",
                                           ConsistencyLevel.ONE);
            cluster.get(1).flush(KEYSPACE);
            cluster.get(1).flush(SchemaConstants.SCHEMA_KEYSPACE_NAME);
            prepareUpgrade(cluster, 1, StorageCompatibilityMode.DSE_6_8);
            assertThatThrownBy(() -> cluster.get(1).startup())
            .hasStackTraceContaining("storage_compatibility_mode DSE_6_8 refuses starting with DSE features: this software " +
                                     "does not support them; remove them on DSE as the preflight report says; found: " +
                                     "[materialized view " + KEYSPACE + ".t_by_v]");
            List<String> opened = cluster.get(1).logs().grep("Opening .*").getResult();
            assertThat(opened).noneMatch(line -> line.contains('/' + KEYSPACE + "/t-") || line.contains('/' + KEYSPACE + "/t_by_v-"));
            // those the view was read from were
            assertThat(opened).anyMatch(line -> line.contains("/system_schema/views-"));
            try
            {
                cluster.get(1).shutdown().get();
            }
            catch (ExecutionException e)
            {
                // a start refused before it set up the cluster metadata leaves parts of the shutdown nothing to stop
            }
        }
    }
}
