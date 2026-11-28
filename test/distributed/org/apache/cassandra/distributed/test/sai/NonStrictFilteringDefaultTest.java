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
package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

/**
 * Without sai_options.non_strict_replica_filtering_enabled, a coordinator in storage compatibility mode NONE lets the
 * replicas relax their filtering, and finds a row whose columns were written to different replicas. In the other
 * modes the replicas filter strictly, and miss it.
 */
public class NonStrictFilteringDefaultTest extends TestBaseImpl
{
    @Test
    public void testDefaultByStorageCompatibilityMode() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.set("hinted_handoff_enabled", false).with(GOSSIP).with(NETWORK))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, a int, b int) WITH read_repair = 'NONE'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(a) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(b) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t (k, a) VALUES (0, 1)"));
            cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.t (k, b) VALUES (0, 2)"));

            boolean none = cluster.get(1).callOnInstance(() -> DatabaseDescriptor.getStorageCompatibilityMode() == StorageCompatibilityMode.NONE);
            Object[][] rows = cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.t WHERE a = 1 AND b = 2"), ConsistencyLevel.ALL);
            if (none)
                assertRows(rows, row(0, 1, 2));
            else
                assertRows(rows);
        }
    }
}
