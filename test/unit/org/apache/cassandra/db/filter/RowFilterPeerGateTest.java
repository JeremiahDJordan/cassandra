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

import java.util.UUID;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.service.StorageService;

/**
 * Tests that {@link RowFilter#validateForPeers} accepts a DataStax-only query (an OR) outside the Apache upgrade path.
 */
public class RowFilterPeerGateTest extends CQLTester
{
    @Test
    public void testLivePeerOfUnknownVersion() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a int, b int)");
        execute("INSERT INTO %s (k, a, b) VALUES (1, 1, 2)");

        // a live peer whose messaging version isn't known yet, as after a restart
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");
        UUID hostId = UUID.randomUUID();
        StorageService.instance.getTokenMetadata().updateHostId(hostId, peer);
        StorageService.instance.getTokenMetadata().updateNormalToken(DatabaseDescriptor.getPartitioner().getRandomToken(), peer);
        Nodes.peers().update(peer, info -> info.setHostId(hostId));
        Gossiper.instance.initializeNodeUnsafe(peer, hostId, 1);

        assertRows(execute("SELECT k FROM %s WHERE a = 1 OR b = 2 ALLOW FILTERING"), row(1));
    }
}
