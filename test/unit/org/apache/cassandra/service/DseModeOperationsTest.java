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

import java.util.UUID;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DseModeChecks;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamResultFuture;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node in a DSE mode refuses the operations that stream with other nodes other than repair, resetting its local
 * schema, and sstableloader streams.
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
    public void testRefused()
    {
        StorageService service = StorageService.instance;
        assertRefused("Decommission", () -> service.decommission(false));
        assertRefused("Move", () -> service.move("0"));
        assertRefused("Removing a node", () -> service.removeNode(UUID.randomUUID().toString()));
        assertRefused("Rebuild", () -> service.rebuild(null));
        assertRefused("Resetting the local schema", service::resetLocalSchema);
        assertRefused("Loading sstables (sstableloader) from " + FBUtilities.getBroadcastAddressAndPort(),
                      () -> StreamResultFuture.createFollower(0, TimeUUID.Generator.nextTimeUUID(), StreamOperation.BULK_LOAD,
                                                              FBUtilities.getBroadcastAddressAndPort(), null,
                                                              MessagingService.current_version, null, PreviewKind.NONE));
        assertThatThrownBy(() -> DseModeChecks.refuseStartInDseMode("Bootstrap")).isInstanceOf(ConfigurationException.class)
                                                                                 .hasMessageStartingWith("Bootstrap isn't available in storage_compatibility_mode DSE_6_8");
    }

    private static void assertRefused(String operation, ThrowingCallable call)
    {
        assertThatThrownBy(call).isInstanceOf(UnsupportedOperationException.class)
                                .hasMessageStartingWith(operation + " isn't available in storage_compatibility_mode DSE_6_8, as ")
                                .hasMessageEndingWith("run it once every node runs in storage_compatibility_mode NONE");
    }
}
