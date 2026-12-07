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

package org.apache.cassandra.nodes;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * The checks of what DSE 6's node files, which a node in a DSE mode keeps, record of the node.
 */
public final class DseNodeRecords
{
    private static final String GRAPH = "Graph";
    private static final String ANALYTICS = "Analytics";

    private DseNodeRecords()
    {
    }

    /**
     * Throws, naming each problem, if this node runs in a DSE mode and DSE's node files record that it ran another DSE
     * release than the mode's, whose files it would write (a node from DSE 6.8 in DSE_6_9 writes SAI files DSE 6.8
     * doesn't read), or that it or a peer runs DSE Graph or Analytics.
     */
    public static void validate()
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (!mode.isDse())
            return;

        List<String> problems = new ArrayList<>();
        CC4NodesFileReader.CC4LocalInfo local = CC4NodesFileReader.tryReadLocal();
        if (local != null)
        {
            String release = releaseProblem(local.dseVersion, mode);
            if (release != null)
                problems.add("this node " + release);
            String features = runningFeatures(local.workloads, local.graph);
            if (features != null)
                problems.add("this node " + features);
        }
        for (CC4NodesFileReader.CC4PeerInfo peer : CC4NodesFileReader.tryReadPeerEntries())
        {
            String features = runningFeatures(peer.workloads, peer.graph);
            if (features != null)
                problems.add(peerProblem(peer.peer.getAddress(), peer.hostId, features));
        }

        if (!problems.isEmpty())
            throw new ConfigurationException(String.format("storage_compatibility_mode %s doesn't start, as DSE's node files show that %s: start " +
                                                           "each node in the DSE mode of the release it ran, and turn DSE Graph and Analytics " +
                                                           "off on every DSE node before the upgrade. DSE records a peer's workloads again " +
                                                           "once the peer runs on DSE with them off; remove a peer that has left with " +
                                                           "nodetool removenode on a DSE node first",
                                                           mode, String.join("; ", problems)),
                                             false);
    }

    private static String peerProblem(InetAddress address, @Nullable UUID hostId, String features)
    {
        return "node " + address.getHostAddress() + " (host id " + hostId + ") " + features;
    }

    /**
     * Why a node that ran DSE {@code dseVersion}, as DSE 6's nodes/local records it, doesn't start in {@code mode}, a
     * DSE mode: it ran another DSE release than the mode's. Null if it starts, or without a recorded release.
     */
    @Nullable
    public static String releaseProblem(@Nullable String dseVersion, StorageCompatibilityMode mode)
    {
        Preconditions.checkArgument(mode.isDse(), "%s isn't a DSE mode", mode);
        String release = mode == StorageCompatibilityMode.DSE_6_8 ? "6.8" : "6.9";
        return dseVersion == null || dseVersion.startsWith(release + '.') ? null : "ran DSE " + dseVersion + ", not DSE " + release;
    }

    /**
     * What a DSE node runs of DSE Graph and Analytics, which this release doesn't serve, by the workloads and the graph
     * flag DSE's node files record for it; null if neither. Search keeps running on DSE nodes beside the indexes
     * upgraded nodes keep without maintaining them.
     */
    @Nullable
    public static String runningFeatures(@Nullable Set<String> workloads, @Nullable Boolean graph)
    {
        if (workloads != null)
        {
            for (String workload : workloads)
            {
                if (workload.contains(GRAPH) || workload.contains(ANALYTICS))
                    return "runs the workloads " + new TreeSet<>(workloads);
            }
        }
        if (Boolean.TRUE.equals(graph))
            return "runs DSE Graph";
        return null;
    }
}
