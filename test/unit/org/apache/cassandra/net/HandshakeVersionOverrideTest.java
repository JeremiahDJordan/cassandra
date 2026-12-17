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

package org.apache.cassandra.net;

import java.util.concurrent.ExecutionException;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.net.OutboundConnectionInitiator.Result;

import static org.apache.cassandra.net.MessagingService.VERSION_30;
import static org.apache.cassandra.net.MessagingService.VERSION_3014;

public class HandshakeVersionOverrideTest
{
    @BeforeClass
    public static void startup()
    {
        // the node runs with -Dds.current_messaging_version=10
        CassandraRelevantProperties.DS_CURRENT_MESSAGING_VERSION.setInt(VERSION_30);
        DatabaseDescriptor.daemonInitialization();
        CommitLog.instance.start();
    }

    @AfterClass
    public static void cleanup() throws InterruptedException
    {
        HandshakeTest.factory.shutdownNow();
    }

    @Test
    public void testPre40HandshakeAboveOverrideVersion() throws ExecutionException, InterruptedException
    {
        Assert.assertEquals(VERSION_30, MessagingService.current_version);

        // a node without the override asks for 11 in a first message before 4.0
        AcceptVersions outbound = new AcceptVersions(VERSION_30, VERSION_3014);
        assertRetryThenSuccessOnVersion30(outbound, MessagingService.accept_messaging);
    }

    @Test
    public void testPre40HandshakeAtOverrideVersion() throws ExecutionException, InterruptedException
    {
        // a node with -Dds.current_messaging_version=11 accepts 10 to 11
        AcceptVersions inbound = new AcceptVersions(VERSION_30, VERSION_3014, MessagingService.accept_messaging.dse);
        assertRetryThenSuccessOnVersion30(new AcceptVersions(VERSION_30, VERSION_3014), inbound);
    }

    private static void assertRetryThenSuccessOnVersion30(AcceptVersions outbound, AcceptVersions inbound) throws ExecutionException, InterruptedException
    {
        Result result = HandshakeTest.handshake(VERSION_3014, outbound, inbound);
        Assert.assertEquals(Result.Outcome.RETRY, result.outcome);
        Assert.assertEquals(VERSION_30, result.retry().withMessagingVersion);

        result = HandshakeTest.handshake(VERSION_30, outbound, inbound);
        Assert.assertEquals(Result.Outcome.SUCCESS, result.outcome);
        Assert.assertEquals(VERSION_30, result.success().messagingVersion);
        result.success().channel.close();
    }
}
