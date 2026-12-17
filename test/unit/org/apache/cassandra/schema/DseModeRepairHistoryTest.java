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

package org.apache.cassandra.schema;

import java.util.Collections;

import com.google.common.collect.ImmutableSet;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.repair.CommonRange;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.schema.SchemaConstants.DISTRIBUTED_KEYSPACE_NAME;
import static org.apache.cassandra.schema.SystemDistributedKeyspace.REPAIR_HISTORY;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;

/**
 * A repair records its start in the repair_history table of DSE 6.8 and 6.9, which has no coordinator_port and
 * participants_v2 columns and which a node on the DSE upgrade path keeps.
 */
public class DseModeRepairHistoryTest extends CQLTester
{
    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Test
    public void testStartInDseDefinition() throws Throwable
    {
        StorageService.instance.setUpDistributedSystemKeyspaces();
        TableMetadata dse = Schema.instance.getTableMetadata(DISTRIBUTED_KEYSPACE_NAME, REPAIR_HISTORY)
                                           .unbuild()
                                           .removeRegularOrStaticColumn(ColumnIdentifier.getInterned("coordinator_port", true))
                                           .removeRegularOrStaticColumn(ColumnIdentifier.getInterned("participants_v2", true))
                                           .build();
        SchemaTestUtil.announceTableUpdate(dse);

        TimeUUID id = nextTimeUUID();
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        Token minimum = Schema.instance.getTableMetadata(DISTRIBUTED_KEYSPACE_NAME, REPAIR_HISTORY).partitioner.getMinimumToken();
        CommonRange range = new CommonRange(ImmutableSet.of(local), Collections.emptySet(), Collections.singleton(new Range<>(minimum, minimum)));
        SystemDistributedKeyspace.startRepairs(id, nextTimeUUID(), "ks", new String[]{ "tbl" }, range);

        assertRows(execute("SELECT coordinator, participants, status FROM " + DISTRIBUTED_KEYSPACE_NAME + '.' + REPAIR_HISTORY + " WHERE keyspace_name = 'ks' AND columnfamily_name = 'tbl'"),
                   row(local.getAddress(), ImmutableSet.of(local.getAddress()), "STARTED"));
    }
}
