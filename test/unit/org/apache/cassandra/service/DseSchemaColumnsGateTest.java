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

import java.util.HashMap;
import java.util.UUID;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node in UPGRADING after DSE_6_8 computes its schema version as DSE does while a ring member runs in DSE_6_8 or
 * DSE_6_9 or doesn't advertise its mode, and as without the mode once none does.
 */
public class DseSchemaColumnsGateTest extends CQLTester
{
    private static final InetAddressAndPort MEMBER = address("127.0.0.2");
    private static final InetAddressAndPort UNKNOWN_MEMBER = address("127.0.0.3");

    private StorageCompatibilityMode mode;

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restore()
    {
        StorageService.instance.getTokenMetadata().removeEndpoint(MEMBER);
        StorageService.instance.getTokenMetadata().removeEndpoint(UNKNOWN_MEMBER);
        start(StorageCompatibilityMode.NONE);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    @Test
    public void testGate()
    {
        // a table, whose rows DSE hashes over fewer columns
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        start(StorageCompatibilityMode.DSE_6_8);
        UUID dseDigest = SchemaKeyspace.calculateSchemaDigest();
        start(StorageCompatibilityMode.UPGRADING);
        assertThat(ApacheUpgradePath.dseModeInRing().isDse()).isFalse();

        // a member in DSE_6_8
        Gossiper.instance.initializeNodeUnsafe(MEMBER, UUID.randomUUID(), MessagingService.current_version, 1);
        StorageService.instance.getTokenMetadata().updateHostId(UUID.randomUUID(), MEMBER);
        advertise("mode=DSE_6_8;compat=DSE_6_8");
        assertThat(ApacheUpgradePath.dseModeInRing().isDse()).isTrue();
        Util.spinAssertEquals(dseDigest, () -> Schema.instance.getVersion(), 10);

        // it moves to UPGRADING
        advertise("mode=UPGRADING;compat=DSE_6_8");
        assertThat(ApacheUpgradePath.dseModeInRing().isDse()).isFalse();
        Util.spinAssertEquals(SchemaKeyspace.calculateSchemaDigest(), () -> Schema.instance.getVersion(), 10);
        assertThat(Schema.instance.getVersion()).isNotEqualTo(dseDigest);

        // a member that doesn't advertise its mode joins, and gossip removes it before the ring does
        StorageService.instance.getTokenMetadata().updateHostId(UUID.randomUUID(), UNKNOWN_MEMBER);
        ApacheUpgradePath.instance.onJoin(UNKNOWN_MEMBER, null);
        assertThat(ApacheUpgradePath.dseModeInRing().isDse()).isTrue();
        ApacheUpgradePath.instance.onRemove(UNKNOWN_MEMBER);
        assertThat(ApacheUpgradePath.dseModeInRing().isDse()).isFalse();
    }

    private static void advertise(String modes)
    {
        VersionedValue value = StorageService.instance.valueFactory.compatibilityModes(modes);
        Gossiper.instance.injectApplicationState(MEMBER, ApacheUpgradePath.GOSSIP_STATE, value);
        ApacheUpgradePath.instance.onChange(MEMBER, ApacheUpgradePath.GOSSIP_STATE, value);
    }

    private static void start(StorageCompatibilityMode mode)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        ApacheUpgradePath.instance.initialize();
        ApacheUpgradePath.instance.beforeGossipStart(new HashMap<>());
    }

    private static InetAddressAndPort address(String address)
    {
        try
        {
            return InetAddressAndPort.getByName(address);
        }
        catch (Exception e)
        {
            throw new AssertionError(e);
        }
    }
}
