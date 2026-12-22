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

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.repair.consistent.admin.SchemaArgsParser;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * The two {@code LocalStrategy} keyspaces a DSE 6 node leaves in the schema are part of the distributed schema, but not
 * of the keyspaces that own token ranges.
 */
public class DseLocalKeyspacesTest
{
    private static final String RING_KEYSPACE = "dse_local_keyspaces_ring";
    private static final String RING_TABLE = "ring_table";
    private static final String DSE_SYSTEM_LOCAL = "dse_system_local";
    private static final String DSE_INSIGHTS_LOCAL = "dse_insights_local";
    private static final String DSE_TABLE = "solr_resources";

    @BeforeClass
    public static void setup()
    {
        ServerTestUtils.prepareServerNoRegister();
    }

    @Test
    public void theDseLocalKeyspacesOwnNoTokenRanges() throws Exception
    {
        // the table as DSE 6.9.26 describes it
        SchemaTestUtil.addOrUpdateKeyspace(KeyspaceMetadata.create(DSE_SYSTEM_LOCAL,
                                                                   KeyspaceParams.local(),
                                                                   Tables.of(TableMetadata.builder(DSE_SYSTEM_LOCAL, DSE_TABLE)
                                                                                          .addPartitionKeyColumn("core_name", UTF8Type.instance)
                                                                                          .addClusteringColumn("resource_name", UTF8Type.instance)
                                                                                          .addRegularColumn("resource_value", BytesType.instance)
                                                                                          .build())));
        SchemaTestUtil.addOrUpdateKeyspace(KeyspaceMetadata.create(DSE_INSIGHTS_LOCAL, KeyspaceParams.local()));
        SchemaTestUtil.addOrUpdateKeyspace(KeyspaceMetadata.create(RING_KEYSPACE,
                                                                   KeyspaceParams.simple(1),
                                                                   Tables.of(TableMetadata.builder(RING_KEYSPACE, RING_TABLE)
                                                                                          .addPartitionKeyColumn("k", UTF8Type.instance)
                                                                                          .addRegularColumn("v", UTF8Type.instance)
                                                                                          .build())));
        assertThat(names(Keyspace.distributed())).contains(RING_KEYSPACE, DSE_SYSTEM_LOCAL, DSE_INSIGHTS_LOCAL);
        assertThat(names(Keyspace.nonLocalStrategy())).contains(RING_KEYSPACE)
                                                      .doesNotContain(DSE_SYSTEM_LOCAL, DSE_INSIGHTS_LOCAL);
        // the default keyspace list of nodetool repair and cleanup, and the non-system keyspaces it is not
        assertThat(StorageService.instance.getNonLocalStrategyKeyspaces()).contains(RING_KEYSPACE)
                                                                         .doesNotContain(DSE_SYSTEM_LOCAL, DSE_INSIGHTS_LOCAL);
        assertThat(StorageService.instance.getNonSystemKeyspaces()).contains(RING_KEYSPACE, DSE_SYSTEM_LOCAL, DSE_INSIGHTS_LOCAL);
        // the tables of nodetool repair_admin without a keyspace argument
        List<String> repairAdminTables = new ArrayList<>();
        for (ColumnFamilyStore cfs : SchemaArgsParser.parse(Collections.emptyList()))
            repairAdminTables.add(cfs.getKeyspaceName() + '.' + cfs.getTableName());
        assertThat(repairAdminTables).contains(RING_KEYSPACE + '.' + RING_TABLE)
                                     .doesNotContain(DSE_SYSTEM_LOCAL + '.' + DSE_TABLE);

        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.2");
        ClusterMetadataTestHelper.addEndpoint(self, DatabaseDescriptor.getPartitioner().getTokenFactory().fromString("10"));
        ClusterMetadataTestHelper.addEndpoint(other, DatabaseDescriptor.getPartitioner().getTokenFactory().fromString("80"));

        // the default keyspace of the range-to-endpoint map is one that owns token ranges: both nodes own some
        List<String> rangeOwners = new ArrayList<>();
        StorageService.instance.getRangeToEndpointMap(null).values().forEach(rangeOwners::addAll);
        assertThat(rangeOwners).contains(self.getHostAddress(false), other.getHostAddress(false));

        // nodetool status without a keyspace: the DSE local keyspaces do not make the ownership meaningless
        LinkedHashMap<InetAddress, Float> ownership = StorageService.instance.effectiveOwnership(null);
        assertThat(ownership).containsOnlyKeys(self.getAddress(), other.getAddress());
        assertEquals(1.0f, ownership.get(self.getAddress()) + ownership.get(other.getAddress()), 0.0001f);
        assertThatThrownBy(() -> StorageService.instance.effectiveOwnership(DSE_SYSTEM_LOCAL))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Ownership values for keyspaces with LocalStrategy are meaningless");
    }

    private static List<String> names(Iterable<Keyspace> keyspaces)
    {
        List<String> names = new ArrayList<>();
        for (Keyspace keyspace : keyspaces)
            names.add(keyspace.getName());
        return names;
    }
}
