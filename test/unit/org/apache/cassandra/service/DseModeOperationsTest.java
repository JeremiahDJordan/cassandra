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

package org.apache.cassandra.service;

import java.net.UnknownHostException;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.Iterables;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DseModeChecks;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.streaming.StreamException;
import org.apache.cassandra.streaming.StreamManager;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamPlan;
import org.apache.cassandra.streaming.StreamResultFuture;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node in a DSE mode refuses stream sessions and the operations that stream with other nodes, other than repair, and,
 * in DSE_6_8 and DSE_6_9, resetting its local schema.
 */
public class DseModeOperationsTest extends CQLTester
{
    private StorageCompatibilityMode mode;

    @Before
    public void setMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    @Test
    public void testRefused() throws UnknownHostException
    {
        StorageService service = StorageService.instance;
        for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_5_1 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(dseMode);
            assertRefused("Decommission", () -> service.decommission(false));
            assertRefused("Move", () -> service.move("0"));
            assertRefused("Removing a node", () -> service.removeNode(UUID.randomUUID().toString()));
            assertRefused("Rebuild", () -> service.rebuild(null));
            for (StreamOperation operation : new StreamOperation[]{ StreamOperation.BULK_LOAD, StreamOperation.BOOTSTRAP })
            {
                TimeUUID plan = TimeUUID.Generator.nextTimeUUID();
                assertRefused(operation.getDescription() + " stream from " + FBUtilities.getBroadcastAddressAndPort(),
                              () -> StreamResultFuture.createFollower(0, plan, operation, FBUtilities.getBroadcastAddressAndPort(), null,
                                                                      MessagingService.current_version, null, PreviewKind.NONE),
                              DseModeChecks.STREAMS_ONLY_FOR_REPAIR);
                assertThat(StreamManager.instance.getReceivingStream(plan)).isNull();
            }
            RangesAtEndpoint none = RangesAtEndpoint.toDummyList(Collections.emptyList());
            StreamResultFuture rebuild = new StreamPlan(StreamOperation.REBUILD).requestRanges(InetAddressAndPort.getByName("127.0.0.10"), "ks", none, none).execute();
            assertThatThrownBy(() -> rebuild.get(1, TimeUnit.MINUTES)).hasCauseInstanceOf(StreamException.class);
            assertThat(Iterables.getOnlyElement(rebuild.getCurrentState().sessions()).failureReason)
                .startsWith("Rebuild stream isn't available in storage_compatibility_mode " + dseMode + " until every node runs in storage_compatibility_mode NONE, as " + DseModeChecks.STREAMS_ONLY_FOR_REPAIR);
            assertThatThrownBy(() -> DseModeChecks.refuseStartInDseMode("Bootstrap")).isInstanceOf(ConfigurationException.class)
                                                                                     .hasMessageStartingWith("Bootstrap isn't available in storage_compatibility_mode " + dseMode);
        }
        assertRefused("Rebuild", () -> service.rebuild(null), "DSE 5.1 nodes don't stream with this release");

        // DSE 5.1 nodes answer the schema pulls of this release
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        assertRefused("Resetting the local schema", service::resetLocalSchema);
    }

    private static void assertRefused(String operation, ThrowingCallable call)
    {
        assertRefused(operation, call, "");
    }

    private static void assertRefused(String operation, ThrowingCallable call, String reason)
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        assertThatThrownBy(call).isInstanceOf(UnsupportedOperationException.class)
                                .hasMessageStartingWith(operation + " isn't available in storage_compatibility_mode " + mode +
                                                        " until every node runs in storage_compatibility_mode NONE, as " + reason);
    }
}
