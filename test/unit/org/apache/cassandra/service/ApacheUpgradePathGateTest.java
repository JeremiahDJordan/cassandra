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

import java.nio.file.StandardOpenOption;
import java.util.Collections;
import java.util.HashMap;
import java.util.UUID;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ApacheUpgradePathGateTest extends CQLTester
{
    @BeforeClass
    public static void setUpApacheUpgradePath() throws Exception
    {
        // in UPGRADING after CASSANDRA_4
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        FileUtils.write(new File(DatabaseDescriptor.getMetadataDirectory(), ApacheUpgradePath.FILE),
                        Collections.singletonList(StorageCompatibilityMode.CASSANDRA_4.name()),
                        StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        ApacheUpgradePath.instance.initialize();
        ApacheUpgradePath.instance.beforeGossipStart(new HashMap<>());
    }

    @Test
    public void testGateEndsWhenNoMemberRunsAtVersion12() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, a int, b int)");
        String or = "SELECT * FROM %s WHERE a = 1 OR b = 1 ALLOW FILTERING";
        String sai = "CREATE CUSTOM INDEX ON %s(a) USING 'StorageAttachedIndex'";
        VersionedValue.VersionedValueFactory values = StorageService.instance.valueFactory;

        // a member in CASSANDRA_4
        InetAddressAndPort modeMember = InetAddressAndPort.getByName("127.0.0.2");
        UUID hostId = UUID.randomUUID();
        Gossiper.instance.initializeNodeUnsafe(modeMember, hostId, MessagingService.VERSION_40, 1);
        Gossiper.instance.injectApplicationState(modeMember, ApplicationState.RELEASE_VERSION, values.releaseVersion("4.0.22.0"));
        Gossiper.instance.injectApplicationState(modeMember, ApacheUpgradePath.GOSSIP_STATE, values.compatibilityModes("mode=CASSANDRA_4;compat=CASSANDRA_4"));
        StorageService.instance.getTokenMetadata().updateHostId(hostId, modeMember);
        ApacheUpgradePath.instance.onJoin(modeMember, null);
        assertThatThrownBy(() -> execute(or)).hasMessageContaining("The OR operator is not supported");
        assertThatThrownBy(() -> createIndex(sai)).hasMessageContaining("index org.apache.cassandra.index.sai.StorageAttachedIndex");
        assertThat(SSTableFormat.Type.current()).isEqualTo(SSTableFormat.Type.BIG);

        // a member of unknown version, which gossip removes before the ring does
        InetAddressAndPort unknownMember = InetAddressAndPort.getByName("127.0.0.3");
        StorageService.instance.getTokenMetadata().updateHostId(UUID.randomUUID(), unknownMember);
        ApacheUpgradePath.instance.onJoin(unknownMember, null);
        ApacheUpgradePath.instance.onRemove(unknownMember);
        StorageService.instance.getTokenMetadata().removeEndpoint(unknownMember);
        assertThatThrownBy(() -> execute(or)).hasMessageContaining("The OR operator is not supported");

        // the member in CASSANDRA_4 moves to UPGRADING
        VersionedValue version = values.networkVersion(MessagingService.VERSION_DS_12);
        Gossiper.instance.injectApplicationState(modeMember, ApplicationState.NET_VERSION, version);
        Gossiper.instance.injectApplicationState(modeMember, ApacheUpgradePath.GOSSIP_STATE, values.compatibilityModes("mode=UPGRADING;compat=CASSANDRA_4"));
        MessagingService.instance().versions.set(modeMember, MessagingService.VERSION_DS_12);
        ApacheUpgradePath.instance.onChange(modeMember, ApplicationState.NET_VERSION, version);
        execute(or);

        // another member of unknown version joins, and gossip removes it before the ring does
        StorageService.instance.getTokenMetadata().updateHostId(UUID.randomUUID(), unknownMember);
        ApacheUpgradePath.instance.onJoin(unknownMember, null);
        assertThatThrownBy(() -> execute(or)).hasMessageContaining("The OR operator is not supported");
        ApacheUpgradePath.instance.onRemove(unknownMember);
        execute(or);
        StorageService.instance.getTokenMetadata().removeEndpoint(unknownMember);
        createIndex(sai);

        // a member of this version pinned to messaging version 12 outside CASSANDRA_4
        InetAddressAndPort pinnedMember = InetAddressAndPort.getByName("127.0.0.4");
        UUID pinnedHostId = UUID.randomUUID();
        Gossiper.instance.initializeNodeUnsafe(pinnedMember, pinnedHostId, MessagingService.VERSION_40, 1);
        Gossiper.instance.injectApplicationState(pinnedMember, ApplicationState.RELEASE_VERSION, values.releaseVersion("4.0.22.0"));
        Gossiper.instance.injectApplicationState(pinnedMember, ApacheUpgradePath.GOSSIP_STATE, values.compatibilityModes("mode=NONE;compat=none"));
        StorageService.instance.getTokenMetadata().updateHostId(pinnedHostId, pinnedMember);
        ApacheUpgradePath.instance.onJoin(pinnedMember, null);
        assertThat(ApacheUpgradePath.isActive()).isFalse();
        assertThat(ApacheUpgradePath.usesApacheSchemaColumns()).isFalse();
    }
}
