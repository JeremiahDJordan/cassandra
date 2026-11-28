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

package org.apache.cassandra.db.filter;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.ConnectionUtils;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.utils.CassandraVersion;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The query options that need every replica on a later messaging version, ANN options (DS 11), index hints (DS 12)
 * and SAI optimizer options (DS 20), are refused while this node has a connection to a replica on an earlier version,
 * such as a DataStax 4.0 node or a DataStax 5.0 node before 5.0.10, which is in the cluster metadata at its own
 * release until the metadata service is initialized.
 */
public class QueryOptionsPeerGateTest extends CQLTester
{
    private static final InetAddressAndPort PEER = InetAddressAndPort.getByNameUnchecked("127.0.0.8");

    private static final String ANN = "SELECT k FROM %s ORDER BY vec ANN OF [1, 1] LIMIT 10 WITH ann_options = {'rerank_k': 10}";
    private static final String INDEX_HINTS = "SELECT k FROM %s WHERE n = 1 WITH included_indexes = {n_idx}";
    private static final String OPTIMIZER = "SELECT k FROM %s WHERE n = 1 WITH optimizer_options = {'use_term_statistics': 'false'}";

    private String keyspace;

    @Before
    public void setup() throws Throwable
    {
        keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '2'}");
        createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, n int, vec vector<float, 2>)");
        createIndex(keyspace, "CREATE INDEX n_idx ON %s(n) USING 'sai'");
        createIndex(keyspace, "CREATE INDEX ON %s(vec) USING 'sai'");
    }

    @After
    public void removePeer()
    {
        MessagingService.instance().closeOutboundNow(PEER);
        MessagingService.instance().versions.reset(PEER);
        NodeId id = ClusterMetadataTestHelper.nodeId(PEER);
        if (id == null)
            return;
        if (ClusterMetadata.current().directory.peerState(id) == NodeState.JOINED)
            ClusterMetadataTestHelper.lazyLeave(PEER, true).prepareLeave().startLeave().midLeave().finishLeave();
        ClusterMetadataTestHelper.unregister(id);
    }

    @Test
    public void testANNOptions()
    {
        assertRefusedBelow(ANN, "4.0.11.0", MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_11,
                           "ANN options are not supported in clusters below DS 11.");
    }

    @Test
    public void testIndexHints()
    {
        assertRefusedBelow(INDEX_HINTS, "4.0.11.0", MessagingService.VERSION_DS_11, MessagingService.VERSION_DS_12,
                           "Index hints are not supported in clusters below DS 12.");
    }

    @Test
    public void testOptimizerOptions()
    {
        assertRefusedBelow(OPTIMIZER, "5.0.7.0", MessagingService.VERSION_DS_12, MessagingService.VERSION_DS_20,
                           "SAI optimizer options are not supported in clusters below DS 20.");
    }

    /**
     * The query is accepted without the peer, refused with it on {@code below}, and accepted again with it on
     * {@code supported}. The peer's release doesn't count.
     */
    private void assertRefusedBelow(String query, String release, int below, int supported, String error)
    {
        executeFormattedQuery(formatQuery(keyspace, query));

        ClusterMetadataTestHelper.register(PEER, DatabaseDescriptor.getLocator().local().datacenter,
                                           DatabaseDescriptor.getLocator().local().rack);
        ClusterMetadataTestHelper.join(PEER, DatabaseDescriptor.getPartitioner().getRandomToken());
        ClusterMetadataTestHelper.setNodeVersion(PEER, new NodeVersion(new CassandraVersion(release), Version.OLD));
        MessagingService.instance().versions.set(PEER, below);
        ConnectionUtils.registerOutbound(PEER);
        assertThatThrownBy(() -> executeFormattedQuery(formatQuery(keyspace, query)))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining(error);

        MessagingService.instance().versions.set(PEER, supported);
        executeFormattedQuery(formatQuery(keyspace, query));
    }
}
