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

package org.apache.cassandra.db;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the DSE modes send to DSE 6 nodes: the read features of messaging version 11, and the verbs DSE 6 accepts.
 */
public class DseModeReadTest extends CQLTester
{
    private StorageCompatibilityMode mode;

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    @Test
    public void testDataStaxOnlyReadFeatures() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c timestamp, a int, b int, m map<int, int>, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c, a, b, m) VALUES (1, '2026-12-04', 1, 2, {1: 1})");
        String or = "SELECT k FROM %s WHERE a = 1 OR b = 2 ALLOW FILTERING";
        String mapRange = "SELECT k FROM %s WHERE m[1] > 0 ALLOW FILTERING";
        String groupByFunction = "SELECT k, max(a) FROM %s WHERE k = 1 GROUP BY k, floor(c, 1h)";
        assertRows(execute(or), row(1));
        assertRows(execute(mapRange), row(1));
        assertRows(execute(groupByFunction), row(1, 1));

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        assertThat(MessagingService.featureVersion()).isEqualTo(VERSION_3014);
        assertInvalidMessage(String.format(RowFilter.DATASTAX_ONLY_FEATURE_ERROR, "The OR operator"), or);
        assertInvalidMessage(String.format(RowFilter.DATASTAX_ONLY_FEATURE_ERROR, "The > operator on a map entry"), mapRange);
        // a statement prepared before the mode changed would be reused
        createTable("CREATE TABLE %s (k int, c timestamp, a int, PRIMARY KEY (k, c)) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        assertInvalidMessage("GROUP BY functions are not supported in storage_compatibility_mode DSE_6_8", groupByFunction);
    }

    @Test
    public void testReadCommandFlags() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        ReadCommand command = Util.cmd(getCurrentColumnFamilyStore(), 1).build()
                                  .copyAsTransientQuery(ReplicaUtils.trans(FBUtilities.getBroadcastAddressAndPort()));
        assertThat(flags(command, MessagingService.VERSION_40) & 0x08).isNotZero();
        assertThat(flags(command, VERSION_3014) & 0x18).isZero();
    }

    @Test
    public void testVerbsOfPre40Peer() throws Throwable
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.10");
        MessagingService.instance().versions.set(peer, VERSION_3014);
        try
        {
            assertThat(Verb.ECHO_REQ.existsInPre40Dialect()).isTrue();
            assertThat(Verb.PAXOS_PREPARE_REQ.existsInPre40Dialect()).isTrue();
            assertThat(Verb.READ_RSP.existsInPre40Dialect()).isTrue();
            assertThat(Verb.PING_REQ.existsInPre40Dialect()).isFalse();
            assertThat(Verb.MULTI_RANGE_REQ.existsInPre40Dialect()).isFalse();
            assertThat(Verb.PAXOS2_PREPARE_REQ.existsInPre40Dialect()).isFalse();

            CompletableFuture<RequestFailureReason> refused = new CompletableFuture<>();
            MessagingService.instance().sendWithCallback(Message.out(Verb.PAXOS2_PREPARE_REQ, NoPayload.noPayload), peer, new RequestCallback<Object>()
            {
                public void onResponse(Message<Object> msg)
                {
                    refused.complete(null);
                }

                public boolean invokeOnFailure()
                {
                    return true;
                }

                public void onFailure(InetAddressAndPort from, RequestFailureReason reason)
                {
                    refused.complete(reason);
                }
            });
            assertThat(refused.get(10, TimeUnit.SECONDS)).isEqualTo(RequestFailureReason.UNKNOWN);
        }
        finally
        {
            MessagingService.instance().versions.reset(peer);
            MessagingService.instance().closeOutbound(peer);
        }
    }

    private static int flags(ReadCommand command, int version) throws Exception
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadCommand.serializer.serialize(command, out, version);
            return out.getData()[1];
        }
    }
}
