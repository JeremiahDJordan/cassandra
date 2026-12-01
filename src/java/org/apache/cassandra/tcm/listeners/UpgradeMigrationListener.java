/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.tcm.listeners;

import java.util.Objects;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.repair.autorepair.AutoRepair;
import org.apache.cassandra.repair.autorepair.AutoRepairUtils;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.migration.Election;
import org.apache.cassandra.tcm.migration.GossipSchemaCoordinator;
import org.apache.cassandra.tcm.migration.UpgradeSourceRecord;
import org.apache.cassandra.utils.CassandraVersion;

/**
 * For handling changes in Cassandra version.
 * One use case is to react to the initial migration from Gossip based metadata in Cassandra 5.0 and earlier. When
 * a node first transitions to using ClusterMetadataService, this listener will update its gossip state with the new
 * nodeId based hostId and ensure that is propagated.
 *
 * Another use is for evolving distributed system tables, this listener can identify when a new Cassandra version has
 * been deployed across the cluster and provides a hook to take actions such as creating new internal tables etc.
 */
public class UpgradeMigrationListener implements ChangeListener
{
    private static final Logger logger = LoggerFactory.getLogger(UpgradeMigrationListener.class);
    public void notifyPostCommit(ClusterMetadata prev, ClusterMetadata next, boolean fromSnapshot)
    {
        if (next.epoch.isAfter(Epoch.FIRST) && Election.instance.isMigrating())
        {
            logger.info("Enacted epoch {}, marking in progress migration complete", next.epoch);
            Election.instance.migrated();
        }

        // the initialization commits after Epoch.FIRST, and a node in gossip mode may apply it from a snapshot
        boolean initialized = (ClusterMetadataService.state(prev) == ClusterMetadataService.State.GOSSIP || prev.epoch.is(Epoch.FIRST))
                              && next.epoch.isAfter(Epoch.FIRST);
        if (initialized)
        {
            GossipSchemaCoordinator.stopStarted();
            if (DatabaseDescriptor.getMetadataDirectory() != null)
                ScheduledExecutors.optionalTasks.execute(() -> {
                    if (UpgradeSourceRecord.read() != null)
                        UpgradeSourceRecord.removeAfterInitialization();
                });
        }

        // system.local gets the node id only if it holds the node's pre-upgrade host id, not when the log is replayed at
        // startup or a new node catches up, as the node at the broadcast address may be another one
        if (initialized && !next.directory.isEmpty())
        {
            NodeId localId = next.myNodeId();
            if (localId != NodeId.UNREGISTERED && Objects.equals(SystemKeyspace.getLocalHostId(), next.directory.hostId(localId)))
            {
                // assigning the local node id is done in Epoch.FIRST in one of two scenarios:
                // * during an upgrade from gossip, as all pre-existing nodes will have an id assigned
                // * during CMS initialization for a brand new cluster iff the local node is the first CMS member
                logger.info("Initialized CMS, updating local host id to {}", localId);
                SystemKeyspace.setLocalHostId(localId.toUUID());
                // the auto-repair history of the node moves to the host id it is known by from now on
                if (AutoRepair.instance.isSetupDone)
                    ScheduledExecutors.optionalTasks.execute(AutoRepairUtils::migrateAutoRepairHistoryForUpgrade);
                if (Gossiper.instance.isEnabled())
                {
                    Gossiper.instance.mergeNodeToGossip(localId, next);
                    if (Gossiper.instance.getQuarantineDisabled())
                        Gossiper.instance.clearQuarantinedEndpoints();
                }
            }
        }

        if (prev.epoch.equals(Epoch.UPGRADE_GOSSIP))
        {
            logger.info("Detected upgrade from gossip mode");
            return;
        }

        CassandraVersion prevMinVersion = prev.directory.clusterMinVersion.cassandraVersion;
        CassandraVersion minVersion = next.directory.clusterMinVersion.cassandraVersion;
        if (prevMinVersion.compareTo(minVersion) == 0 || (prev.epoch.is(Epoch.EMPTY) && fromSnapshot))
        {
            // nothing to do if the min version in the cluster has not changed
            // likewise, we don't need to trigger if applying a snapshot to a previously empty cluster metadata for e.g.
            // when replaying at startup
            logger.debug("Cluster min version has not changed, nothing to do");
        }
    }
}
