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

package org.apache.cassandra.tracing;

import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * In storage_compatibility_mode DSE_6_8 and DSE_6_9, and in UPGRADING after them, the trace rows have no port columns,
 * which DSE's system_traces doesn't have.
 */
public class TraceKeyspaceDseTest extends CQLTester
{
    private static final ByteBuffer SESSION = nextTimeUUID().toBytes();

    private StorageCompatibilityMode mode;

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        start(StorageCompatibilityMode.NONE);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    @Test
    public void testPortColumns()
    {
        assertThat(Gossiper.instance.hasMajorVersion3OrUnknownNodes()).isFalse();
        for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 })
        {
            start(dseMode);
            assertThat(columns(startSession())).contains("coordinator").doesNotContain("coordinator_port");
            assertThat(columns(event())).contains("source").doesNotContain("source_port");
            start(StorageCompatibilityMode.UPGRADING);
            assertThat(columns(startSession())).contains("coordinator").doesNotContain("coordinator_port");
            assertThat(columns(event())).contains("source").doesNotContain("source_port");
        }

        start(StorageCompatibilityMode.NONE);
        assertThat(columns(startSession())).contains("coordinator", "coordinator_port");
        assertThat(columns(event())).contains("source", "source_port");
    }

    private static void start(StorageCompatibilityMode mode)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        ApacheUpgradePath.instance.initialize();
        ApacheUpgradePath.instance.beforeGossipStart(new HashMap<>());
    }

    private static Mutation startSession()
    {
        return TraceKeyspace.makeStartSessionMutation(SESSION, InetAddress.getLoopbackAddress(), Collections.emptyMap(), "request",
                                                      FBUtilities.now().toEpochMilli(), "QUERY", 60);
    }

    private static Mutation event()
    {
        return TraceKeyspace.makeEventMutation(SESSION, "activity", 10, "thread", 60);
    }

    private static List<String> columns(Mutation mutation)
    {
        PartitionUpdate update = mutation.getPartitionUpdates().iterator().next();
        return update.columns().regulars.stream().map(c -> c.name.toString()).collect(Collectors.toList());
    }
}
