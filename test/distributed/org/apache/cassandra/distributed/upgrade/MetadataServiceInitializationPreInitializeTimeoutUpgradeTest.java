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
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Transformation;

import static org.apache.cassandra.schema.DistributedMetadataLogKeyspace.TABLE_NAME;
import static org.apache.cassandra.schema.SchemaConstants.METADATA_KEYSPACE_NAME;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The initialization of the metadata service of a cluster upgraded from DataStax 5.0 whose first metadata log entry
 * times out.
 */
public class MetadataServiceInitializationPreInitializeTimeoutUpgradeTest extends MetadataServiceInitializationTestBase
{
    /**
     * The first insert of the pre-initialize entry is applied but times out: it is retried, and the initialization
     * completes with both entries in the log.
     */
    @Test
    public void testPreInitializeTimeout() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            Faults.hold("timeout-preinitialize", "127.0.0.1");
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            assertThat(cluster.get(1).logs().grep("Timed out inserting the pre-initialize entry").getResult()).isNotEmpty();
            for (int n = 1; n <= 3; n++)
                awaitInitialized(cluster.get(n));
            assertThat(kind(cluster.get(1), Epoch.FIRST)).isEqualTo(Transformation.Kind.PRE_INITIALIZE_CMS.id);
            assertThat(kind(cluster.get(1), Epoch.FIRST.nextEpoch())).isEqualTo(Transformation.Kind.INITIALIZE_CMS.id);
        }
    }

    private static Object kind(IUpgradeableInstance node, Epoch epoch)
    {
        Object[][] rows = node.executeInternal("SELECT kind FROM " + METADATA_KEYSPACE_NAME + '.' + TABLE_NAME + " WHERE epoch = ?", epoch.getEpoch());
        assertThat(rows.length).isEqualTo(1);
        return rows[0][0];
    }
}
