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
package org.apache.cassandra.hints;

import java.util.UUID;

import com.google.common.collect.ImmutableMap;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageServiceGossipModeHostIdTest;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.hints.HintsTestUtil.writeAndFlushHints;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class HintsGossipModeTest
{
    private static final UUID PEER_HOST_ID = UUID.randomUUID();
    private static final UUID OTHER_HOST_ID = UUID.randomUUID();
    private static InetAddressAndPort peer;
    private static UUID peerNodeId;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.prepareServerNoRegister();
        peer = InetAddressAndPort.getByName("127.0.0.2");
        ClusterMetadata metadata = StorageServiceGossipModeHostIdTest.setGossipModeMetadata(ImmutableMap.of(peer, PEER_HOST_ID,
                                                                                                             InetAddressAndPort.getByName("127.0.0.3"), OTHER_HOST_ID));
        peerNodeId = metadata.directory.peerId(peer).toUUID();
        HintsService.instance.pauseDispatch();
    }

    @Test
    public void testHintsUnderBothIds()
    {
        // hints for the peer stored under its pre-upgrade host id and under its node id
        TableMetadata table = SchemaLoader.standardCFMD("ks", "t").build();
        HintsStore preUpgrade = writeAndFlushHints(table, PEER_HOST_ID, 2);
        long written = Clock.Global.currentTimeMillis();
        while (Clock.Global.currentTimeMillis() <= written)
            Thread.yield();
        HintsStore upgraded = writeAndFlushHints(table, peerNodeId, 2);
        HintsStore other = writeAndFlushHints(table, OTHER_HOST_ID, 2);

        assertTrue(preUpgrade.findOldestHintTimestamp() < upgraded.findOldestHintTimestamp());
        assertEquals(preUpgrade.findOldestHintTimestamp(), HintsService.instance.findOldestHintTimestamp(peer, peerNodeId));

        HintsService.instance.deleteAllHintsForEndpoint(peer);
        assertFalse(preUpgrade.hasFiles());
        assertFalse(upgraded.hasFiles());
        assertTrue(other.hasFiles());
    }
}
