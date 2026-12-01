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
package org.apache.cassandra.streaming;

import java.util.Collections;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.streaming.async.NettyStreamingConnectionFactory;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The tables of a keyspace a stream session sends: none that the peer's messaging version doesn't have.
 */
public class StreamSessionPeerTablesTest
{
    private static InetAddressAndPort peer;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.prepareServer();
        peer = InetAddressAndPort.getByName("127.0.0.2");
    }

    @After
    public void tearDown()
    {
        MessagingService.instance().versions.reset(peer);
    }

    @Test
    public void testFollowerSendsByStreamVersion()
    {
        // a node of this release at the address of the DataStax 5.0 node it replaced
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_21);
        assertTrue(sendsDictionaries(true, MessagingService.VERSION_DS_30));
        // a node rolled back to DataStax 5.0
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_30);
        assertFalse(sendsDictionaries(true, MessagingService.VERSION_DS_21));
    }

    @Test
    public void testInitiatorSendsByKnownVersion()
    {
        // an initiator's session is made with this node's version before it connects
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_21);
        assertFalse(sendsDictionaries(false, MessagingService.current_version));
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_30);
        assertTrue(sendsDictionaries(false, MessagingService.current_version));
    }

    private static boolean sendsDictionaries(boolean follower, int streamVersion)
    {
        StreamSession session = new StreamSession(StreamOperation.BOOTSTRAP, peer, new NettyStreamingConnectionFactory(), null,
                                                  streamVersion, follower, 0, null, PreviewKind.NONE);
        return session.getColumnFamilyStores(SystemDistributedKeyspace.NAME, Collections.emptyList())
                      .stream()
                      .anyMatch(store -> store.name.equals(SystemDistributedKeyspace.COMPRESSION_DICTIONARIES));
    }
}
