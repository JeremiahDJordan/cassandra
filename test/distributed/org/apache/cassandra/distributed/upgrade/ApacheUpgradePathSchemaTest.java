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
import org.apache.cassandra.distributed.api.IUpgradeableInstance;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.ClusterUtils.recordOwnMessagingVersions;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node of this build moved from storage_compatibility_mode CASSANDRA_5 to UPGRADING has the same schema version as
 * an Apache node, for the internal keyspaces each node defines itself and for schema changes made through the Apache
 * node, and refuses to coordinate schema changes beside it.
 */
public class ApacheUpgradePathSchemaTest extends ApacheMixedClusterTestBase
{
    @Test
    public void testSchemaVersionsAgree() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(2,
                                                       config -> {
                                                           config.set("user_defined_functions_enabled", true);
                                                           if (config.num() == 2)
                                                               config.set("storage_compatibility_mode", "CASSANDRA_5");
                                                       },
                                                       apacheVersion(), CURRENT_VERSION))
        {
            IUpgradeableInstance apache = cluster.get(1);
            IUpgradeableInstance current = cluster.get(2);
            current.shutdown().get();
            current.config().set("storage_compatibility_mode", "UPGRADING");
            current.startup(cluster);
            awaitLiveMembers(cluster);
            assertSchemaAgreement(cluster);

            // the Apache node doesn't push to the node of this build, which pulls each change
            recordOwnMessagingVersions(cluster);
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"), false, apache);
            cluster.schemaChange(withKeyspace("CREATE TYPE %s.address (street text, zip int)"), false, apache);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int, ck int, v text, a frozen<address>, m map<int, text>, PRIMARY KEY (pk, ck)) " +
                                              "WITH CLUSTERING ORDER BY (ck DESC) AND comment = 'c' AND gc_grace_seconds = 3600 " +
                                              "AND compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': '16'}"), false, apache);
            cluster.schemaChange(withKeyspace("CREATE INDEX tbl_v ON %s.tbl (v) USING 'sai'"), false, apache);
            cluster.schemaChange(withKeyspace("CREATE FUNCTION %s.plus (a int, b int) CALLED ON NULL INPUT RETURNS int " +
                                              "LANGUAGE java AS 'return a == null || b == null ? null : a + b;'"), false, apache);
            cluster.schemaChange(withKeyspace("CREATE AGGREGATE %s.total (int) SFUNC plus STYPE int INITCOND 0"), false, apache);
            // pulled by the node of this build, which was down, from the Apache node
            current.shutdown().get();
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH comment = 'pulled'"), true, apache);
            current.startup(cluster);
            awaitLiveMembers(cluster);
            assertSchemaAgreement(cluster);

            assertThatThrownBy(() -> current.coordinator().execute(withKeyspace("ALTER TABLE %s.tbl WITH comment = 'altered'"), ALL))
            .hasMessageContaining("Refused while the Apache upgrade path is active, as the members [/127.0.0.1:7012] don't advertise their storage_compatibility_mode");
            assertSchemaAgreement(cluster);
        }
    }
}
